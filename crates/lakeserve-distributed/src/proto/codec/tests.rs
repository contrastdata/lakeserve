use std::collections::BTreeSet;

use datafusion::arrow::array::{Array, ArrayRef, RecordBatch};
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::logical_expr::ScalarUDFImpl;
use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion::physical_expr::HigherOrderFunctionExpr;
use datafusion::physical_expr::projection::{ProjectionExpr, ProjectionExprs};
use datafusion::physical_expr_common::physical_expr::proto_decode::PhysicalExprDecode;
use datafusion::physical_expr_common::physical_expr::proto_encode::PhysicalExprEncode;
use datafusion::physical_plan::fingerprint::{Fingerprint, Fingerprinter};
use datafusion_proto::protobuf::PhysicalExprNode;
use lakeserve_function::scalar::math::spark_try_arithmetic::TryOperation;
use lakeserve_function::scalar::spark_cast::SparkCast;

use super::*;

struct UnusedPhysicalExprCodecContext;

impl PhysicalExprDecode for UnusedPhysicalExprCodecContext {
    fn decode(&self, _node: &PhysicalExprNode, _schema: &Schema) -> Result<Arc<dyn PhysicalExpr>> {
        plan_err!("nested expression decoding is not used by this test")
    }
}

impl PhysicalExprEncode for UnusedPhysicalExprCodecContext {
    fn encode(&self, _expr: &Arc<dyn PhysicalExpr>) -> Result<PhysicalExprNode> {
        plan_err!("nested expression encoding is not used by this test")
    }
}

fn round_trip_udf(udf: ScalarUDF) -> Result<Arc<ScalarUDF>> {
    let codec = RemoteExecutionCodec;
    let name = udf.name().to_string();
    let mut buf = vec![];
    codec.try_encode_udf(&udf, &mut buf)?;
    codec.try_decode_udf(&name, &buf)
}

fn round_trip_udaf(udaf: AggregateUDF) -> Result<Arc<AggregateUDF>> {
    let codec = RemoteExecutionCodec;
    let name = udaf.name().to_string();
    let mut buf = vec![];
    codec.try_encode_udaf(&udaf, &mut buf)?;
    codec.try_decode_udaf(&name, &buf)
}

#[test]
fn test_round_trip_vector_avg_udaf() -> Result<()> {
    let decoded = round_trip_udaf(AggregateUDF::from(VectorAvg::new()))?;

    assert!(decoded.inner().downcast_ref::<VectorAvg>().is_some());
    assert_eq!(decoded.name(), "vector_avg");

    Ok(())
}

#[test]
fn test_round_trip_sum_subtotals() -> Result<()> {
    let f = SumSubtotals::udaf();
    let decoded = round_trip_udaf(f.as_ref().clone())?;
    assert_eq!(decoded, f);
    let registration = |function: &AggregateUDF| {
        let mut state = Fingerprinter::part();
        function.fingerprint_registration(&mut state);
        state.finish()
    };
    assert_eq!(registration(&decoded), registration(&f));
    assert_eq!(registration(&SumSubtotals::udaf()), registration(&f));
    let ty = DataType::Decimal128(25, 2);
    assert_eq!(decoded.return_type(std::slice::from_ref(&ty))?, ty);
    assert!(decoded.return_type(&[DataType::Float64]).is_err());
    Ok(())
}

#[test]
fn test_round_trip_vector_sum_udaf() -> Result<()> {
    let decoded = round_trip_udaf(AggregateUDF::from(VectorSum::new()))?;

    assert!(decoded.inner().downcast_ref::<VectorSum>().is_some());
    assert_eq!(decoded.name(), "vector_sum");

    Ok(())
}

/// The functions that plan `avg` beside a distinct aggregate as states and their merge
/// travel to workers with the function they wrap, here Spark's `avg` and a default one.
#[test]
fn test_round_trip_state_and_merge_of_an_aggregate() -> Result<()> {
    use datafusion::functions_aggregate::stddev::stddev_udaf;
    use lakeserve_function::aggregate::avg::spark_avg_udaf;

    let codec = RemoteExecutionCodec;
    let arg_fields = vec![Arc::new(Field::new("v", DataType::Decimal128(10, 2), true))];
    for function in [spark_avg_udaf(), stddev_udaf()] {
        let state = AggregateUDF::from(AggregateState::new(Arc::clone(&function)));
        let merge = AggregateUDF::from(AggregateMerge::new(
            Arc::clone(&function),
            arg_fields.clone(),
        ));
        for udaf in [state, merge] {
            let mut buf = vec![];
            codec.try_encode_udaf(&udaf, &mut buf)?;
            assert!(!buf.is_empty());
            let decoded = codec.try_decode_udaf(udaf.name(), &buf)?;
            assert_eq!(decoded.as_ref(), &udaf);
        }
    }
    Ok(())
}

#[tokio::test]
async fn test_round_trip_spark_avg_rounds_decimals_half_away_from_zero() -> Result<()> {
    use datafusion::arrow::array::{Decimal128Array, Int32Array};
    use datafusion::common::assert_batches_sorted_eq;
    use datafusion::physical_expr::aggregate::AggregateExprBuilder;
    use datafusion::physical_expr::expressions::col;
    use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy};
    use datafusion::physical_plan::collect;
    use lakeserve_function::aggregate::avg::spark_avg_udaf;

    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int32, false),
        Field::new("v", DataType::Decimal128(10, 2), false),
    ]));
    // Averages of 2/3 and -2/3 hundredths, kept to six decimal places.
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int32Array::from(vec![1, 1, 1, 2, 2, 2])),
            Arc::new(
                Decimal128Array::from(vec![1, 1, 0, -1, -1, 0]).with_precision_and_scale(10, 2)?,
            ),
        ],
    )?;
    let input = MemorySourceConfig::try_new_exec(&[vec![batch]], Arc::clone(&schema), None)?;
    let avg = Arc::new(
        AggregateExprBuilder::new(spark_avg_udaf(), vec![col("v", &schema)?])
            .schema(Arc::clone(&schema))
            .alias("avg(v)")
            .build()?,
    );
    let group_by = PhysicalGroupBy::new_single(vec![(col("k", &schema)?, "k".to_string())]);
    let partial = Arc::new(AggregateExec::try_new(
        AggregateMode::Partial,
        group_by.clone(),
        vec![Arc::clone(&avg)],
        vec![None],
        input,
        Arc::clone(&schema),
    )?);
    let plan = Arc::new(AggregateExec::try_new(
        AggregateMode::Final,
        group_by.as_final(),
        vec![avg],
        vec![None],
        partial,
        schema,
    )?);

    let codec = RemoteExecutionCodec;
    let bytes = crate::proto::encode_remote_physical_plan(&codec, plan)?;
    let decoded =
        crate::proto::decode_remote_physical_plan(&TaskContext::default(), &codec, &bytes)?;
    let mut aggregates = 0;
    decoded.apply(|node| {
        if let Some(aggregate) = node.downcast_ref::<AggregateExec>() {
            for expr in aggregate.aggr_expr() {
                assert!(expr.fun().inner().is::<SparkAvg>());
                aggregates += 1;
            }
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    assert_eq!(aggregates, 2);

    let batches = collect(decoded, Arc::new(TaskContext::default())).await?;
    assert_batches_sorted_eq!(
        [
            "+---+-----------+",
            "| k | avg(v)    |",
            "+---+-----------+",
            "| 1 | 0.006667  |",
            "| 2 | -0.006667 |",
            "+---+-----------+",
        ],
        &batches
    );
    Ok(())
}

fn downcast_udf<'a, T: ScalarUDFImpl>(udf: &'a ScalarUDF, name: &str) -> Result<&'a T> {
    udf.inner()
        .downcast_ref::<T>()
        .ok_or_else(|| plan_datafusion_err!("decoded UDF should be {name}"))
}

fn round_trip_udwf(udwf: WindowUDF) -> Result<Arc<WindowUDF>> {
    round_trip_udwf_arc(Arc::new(udwf))
}

fn round_trip_udwf_arc(udwf: Arc<WindowUDF>) -> Result<Arc<WindowUDF>> {
    let codec = RemoteExecutionCodec;
    let name = udwf.name().to_string();
    let mut buf = vec![];
    codec.try_encode_udwf(udwf.as_ref(), &mut buf)?;
    codec.try_decode_udwf(&name, &buf)
}

#[test]
fn round_trip_iceberg_metadata_relation_preserves_work_assignment() -> Result<()> {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "file_path",
        DataType::Utf8,
        false,
    )]));
    let scan = serde_json::json!({
        "table_url": "s3://bucket/table",
        "metadata_location": "s3://bucket/table/metadata/v7.metadata.json",
        "relation": "Files", "source": {"ManifestEntries": {
            "groups": [[], []],
            "selection": {"statuses": ["ADDED", "EXISTING"], "content": null}
        }},
        "projection": [0], "limit": 12
    });
    let metadata = IcebergMetadataRelationExec::try_from_serialized(schema, &scan.to_string())?;
    let expected_scan = metadata.serialized_scan()?;
    let codec = RemoteExecutionCodec;
    let bytes = try_encode_physical_plan(&codec, Arc::new(metadata))?;
    let decoded = try_decode_physical_plan(&TaskContext::default(), &codec, &bytes)?;
    let decoded = decoded
        .downcast_ref::<IcebergMetadataRelationExec>()
        .ok_or_else(|| plan_datafusion_err!("expected metadata relation scan"))?;
    assert_eq!(decoded.serialized_scan()?, expected_scan);
    assert_eq!(
        decoded.properties().output_partitioning().partition_count(),
        2
    );

    Ok(())
}

#[test]
fn test_round_trip_lake_procedure_preserves_bound_call() -> Result<()> {
    use lakeserve_iceberg::physical_plan::IcebergProcedureExec;
    use lakeserve_source::lakeprocedure::{
        LakeProcedure, LakeProcedureAccess, LakeProcedureCall, LakeProcedureInvocation,
        LakeProcedureInvocationId, LakeProcedureRootPlacement, LakeProcedureTarget,
    };

    let procedure = LakeProcedure {
        name: "mutate".to_string(),
        parameters: vec![],
        output: vec![],
        access: LakeProcedureAccess::MetadataCommit,
        target: LakeProcedureTarget::Catalog,
    };
    let call = LakeProcedureCall {
        invocation_id: LakeProcedureInvocationId("invocation-1".to_string()),
        catalog: "test".to_string(),
        namespace: vec!["system".to_string()],
        lake_source: "iceberg".to_string(),
        target: None,
        invocation: LakeProcedureInvocation {
            procedure: procedure.clone(),
            arguments: vec![],
        },
    };
    let implementation: Arc<dyn ExecutionPlan> = Arc::new(
        IcebergProcedureExec::try_new_from_serialized_table(call.clone(), "")?,
    );
    let plan: Arc<dyn ExecutionPlan> = Arc::new(LakeProcedureExec::try_new(
        call.clone(),
        implementation,
        LakeProcedureRootPlacement::Distributed,
    )?);

    let codec = RemoteExecutionCodec;
    let bytes = try_encode_physical_plan(&codec, plan)?;
    let decoded = try_decode_physical_plan(&TaskContext::default(), &codec, &bytes)?;
    let decoded = decoded
        .downcast_ref::<LakeProcedureExec>()
        .ok_or_else(|| plan_datafusion_err!("decoded plan is not a LakeProcedureExec"))?;

    assert_eq!(decoded.call(), &call);
    assert_eq!(decoded.schema(), procedure.schema());
    assert!(decoded.input().is::<IcebergProcedureExec>());
    assert_eq!(
        decoded.root_placement(),
        LakeProcedureRootPlacement::Distributed
    );

    let mut different_call = call.clone();
    different_call.invocation_id = LakeProcedureInvocationId("different-invocation".to_string());
    let implementation: Arc<dyn ExecutionPlan> = Arc::new(
        IcebergProcedureExec::try_new_from_serialized_table(different_call, "")?,
    );
    let plan: Arc<dyn ExecutionPlan> = Arc::new(LakeProcedureExec::try_new(
        call,
        implementation,
        LakeProcedureRootPlacement::Distributed,
    )?);
    let error = match try_encode_physical_plan(&codec, plan) {
        Err(error) => error.to_string(),
        Ok(_) => return plan_err!("mismatched procedure calls should not encode"),
    };
    assert!(error.contains("implementation call does not match its engine boundary"));
    Ok(())
}

#[test]
fn test_round_trip_recursive_query_preserves_output_schema_and_limits() -> Result<()> {
    use datafusion::arrow::datatypes::{DataType, Field};
    use datafusion::physical_plan::empty::EmptyExec;

    let static_schema = Arc::new(Schema::new(vec![Field::new(
        "value",
        DataType::Int32,
        false,
    )]));
    let output_schema = Arc::new(Schema::new(vec![Field::new(
        "value",
        DataType::Int32,
        true,
    )]));
    let static_term: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(Arc::clone(&static_schema)));
    let recursive_term: Arc<dyn ExecutionPlan> =
        Arc::new(EmptyExec::new(Arc::clone(&output_schema)));
    let limits = RecursionLimits {
        levels: Some(100),
        rows: None,
    };
    let plan = Arc::new(
        RecursiveQueryExec::try_new(
            "numbers".to_string(),
            Arc::clone(&output_schema),
            static_term,
            recursive_term,
            false,
        )?
        .with_limits(limits)
        .with_fetch(Some(7)),
    );

    let codec = RemoteExecutionCodec;
    let bytes = try_encode_physical_plan(&codec, plan)?;
    let decoded = try_decode_physical_plan(&TaskContext::default(), &codec, &bytes)?;
    let recursive_query = decoded
        .downcast_ref::<RecursiveQueryExec>()
        .ok_or_else(|| plan_datafusion_err!("decoded plan is not a RecursiveQueryExec"))?;

    assert_eq!(recursive_query.limits(), limits);
    assert_eq!(recursive_query.fetch(), Some(7));
    assert_eq!(recursive_query.schema(), output_schema);
    assert_eq!(recursive_query.static_term().schema(), output_schema);
    assert_eq!(recursive_query.recursive_term().schema(), output_schema);
    Ok(())
}

#[test]
fn test_round_trip_input_file_metadata_source_preserves_projection() -> Result<()> {
    use datafusion::config::ConfigOptions;
    use datafusion::datasource::physical_plan::FileGroup;
    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion::physical_expr::ScalarFunctionExpr;
    use lakeserve_common_datafusion::input_file::projection_references_input_file_metadata;

    let input_schema = Arc::new(Schema::new(vec![Field::new(
        "value",
        DataType::Int64,
        false,
    )]));
    let config_options = Arc::new(ConfigOptions::default());
    let input_file_name = Arc::new(ScalarFunctionExpr::try_new(
        Arc::new(ScalarUDF::from(InputFileNameFunc::new())),
        vec![],
        input_schema.as_ref(),
        Arc::clone(&config_options),
    )?) as Arc<dyn PhysicalExpr>;
    let block_start = Arc::new(ScalarFunctionExpr::try_new(
        Arc::new(ScalarUDF::from(InputFileBlockStartFunc::new())),
        vec![],
        input_schema.as_ref(),
        Arc::clone(&config_options),
    )?) as Arc<dyn PhysicalExpr>;
    let block_length = Arc::new(ScalarFunctionExpr::try_new(
        Arc::new(ScalarUDF::from(InputFileBlockLengthFunc::new())),
        vec![],
        input_schema.as_ref(),
        config_options,
    )?) as Arc<dyn PhysicalExpr>;
    let projection = ProjectionExprs::new(vec![
        ProjectionExpr::new(input_file_name, "file_name"),
        ProjectionExpr::new(block_start, "block_start"),
        ProjectionExpr::new(block_length, "block_length"),
    ]);
    let parquet_source =
        Arc::new(ParquetSource::new(Arc::clone(&input_schema))) as Arc<dyn FileSource>;
    let metadata_source = Arc::new(InputFileMetadataSource::try_new_with_projection(
        parquet_source,
        projection,
    )?) as Arc<dyn FileSource>;
    let file_scan = FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), metadata_source)
        .with_file_groups(vec![FileGroup::from(vec![])])
        .build();
    let scan = DataSourceExec::new(Arc::new(file_scan));
    let expected_schema = scan.schema();
    let plan = Arc::new(RemoteDataSourceExec::new(&scan)) as Arc<dyn ExecutionPlan>;

    let codec = RemoteExecutionCodec;
    let bytes = try_encode_physical_plan(&codec, plan)?;
    let decoded = try_decode_physical_plan(&TaskContext::default(), &codec, &bytes)?;
    let scan = decoded
        .downcast_ref::<DataSourceExec>()
        .ok_or_else(|| plan_datafusion_err!("decoded plan is not a DataSourceExec"))?;
    let config = scan
        .data_source()
        .downcast_ref::<FileScanConfig>()
        .ok_or_else(|| plan_datafusion_err!("decoded data source is not a file scan"))?;
    let source = config
        .file_source
        .downcast_ref::<InputFileMetadataSource>()
        .ok_or_else(|| plan_datafusion_err!("decoded file source lost metadata wrapper"))?;

    assert_eq!(decoded.schema(), expected_schema);
    assert_eq!(
        source
            .metadata_projection()
            .iter()
            .map(|expression| expression.alias.as_str())
            .collect::<Vec<_>>(),
        ["file_name", "block_start", "block_length"]
    );
    assert!(projection_references_input_file_metadata(
        source.metadata_projection()
    ));
    Ok(())
}

#[test]
fn test_round_trip_partitioned_top_k_preserves_window_fn_kind() -> Result<()> {
    use datafusion::physical_plan::empty::EmptyExec;

    let schema = Arc::new(Schema::new(vec![
        Field::new("partition", DataType::Int64, false),
        Field::new("value", DataType::Int64, false),
    ]));
    let partition = Arc::new(Column::new("partition", 0)) as Arc<dyn PhysicalExpr>;
    let value = Arc::new(Column::new("value", 1)) as Arc<dyn PhysicalExpr>;
    let ordering = LexOrdering::new([
        PhysicalSortExpr::new_default(partition),
        PhysicalSortExpr::new_default(value),
    ])
    .ok_or_else(|| plan_datafusion_err!("expected non-empty top-k ordering"))?;
    let input: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(schema));
    let codec = RemoteExecutionCodec;

    for window_fn_kind in [WindowFnKind::RowNumber, WindowFnKind::Rank] {
        let plan = Arc::new(PartitionedTopKExec::try_new(
            Arc::clone(&input),
            ordering.clone(),
            1,
            3,
            window_fn_kind,
        )?);
        let bytes = try_encode_physical_plan(&codec, plan)?;
        let decoded = try_decode_physical_plan(&TaskContext::default(), &codec, &bytes)?;
        let decoded = decoded
            .downcast_ref::<PartitionedTopKExec>()
            .ok_or_else(|| plan_datafusion_err!("decoded plan is not a PartitionedTopKExec"))?;

        assert_eq!(decoded.fn_kind(), window_fn_kind);
        assert_eq!(decoded.partition_prefix_len(), 1);
        assert_eq!(decoded.fetch(), 3);
        assert_eq!(decoded.expr().len(), 2);
    }
    Ok(())
}

#[test]
fn test_decode_partitioned_top_k_rejects_invalid_window_fn_kind() -> Result<()> {
    let Err(unspecified) = RemoteExecutionCodec::try_decode_partitioned_top_k_window_fn_kind(
        r#gen::PartitionedTopKWindowFnKind::Unspecified as i32,
    ) else {
        return plan_err!("unspecified window function kind must be rejected");
    };
    assert!(unspecified.to_string().contains("unspecified"));

    let Err(invalid) = RemoteExecutionCodec::try_decode_partitioned_top_k_window_fn_kind(i32::MAX)
    else {
        return plan_err!("invalid window function kind must be rejected");
    };
    assert!(invalid.to_string().contains("invalid"));
    Ok(())
}

#[tokio::test]
async fn test_round_trip_iceberg_writer_preserves_write_context() -> Result<()> {
    use datafusion::arrow::datatypes::{DataType, Field};
    use datafusion::physical_plan::empty::EmptyExec;

    let input_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
    let table_url = Url::parse("file:///tmp/iceberg-codec-context/")
        .map_err(|error| plan_datafusion_err!("{error}"))?;
    let options = IcebergWriterExecOptions {
        write_data_path: Some("pinned-data".to_string()),
        text_indexes: true,
        ..Default::default()
    };
    let write_context = lakeserve_iceberg::physical_plan::prepare_iceberg_write_context(
        &table_url,
        None,
        &options,
        &[],
        &PhysicalSinkMode::Append,
        input_schema.as_ref(),
    )?;
    let expected_data_location = write_context.data_location.clone();
    let plan: Arc<dyn ExecutionPlan> = Arc::new(IcebergWriterExec::new(
        Arc::new(EmptyExec::new(input_schema)),
        table_url,
        vec![],
        PhysicalSinkMode::Append,
        false,
        options,
        write_context,
    )?);

    let codec = RemoteExecutionCodec;
    let bytes = try_encode_physical_plan(&codec, plan)?;
    let decoded = try_decode_physical_plan(&TaskContext::default(), &codec, &bytes)?;
    let independent = try_decode_physical_plan(&TaskContext::default(), &codec, &bytes)?;
    let mut seen =
        lakeserve_iceberg::physical_plan::writer_completion::WriterCompletions::default();
    for task in [Arc::clone(&decoded), independent] {
        let mut expected =
            lakeserve_iceberg::physical_plan::writer_completion::WriterCompletions::for_plan(
                &task,
            )?;
        assert!(expected.finish().is_err());
        for batch in
            datafusion::physical_plan::collect(task, Arc::new(TaskContext::default())).await?
        {
            for meta in
                lakeserve_iceberg::physical_plan::action_schema::decode_actions_and_meta_from_batch(
                    &batch,
                )?
                .2
            {
                expected.observe(&meta)?;
                seen.observe(&meta)?;
            }
        }
        expected.finish()?;
    }
    seen.finish()?;
    let writer = decoded
        .downcast_ref::<IcebergWriterExec>()
        .ok_or_else(|| plan_datafusion_err!("decoded plan is not an IcebergWriterExec"))?;

    assert!(writer.write_context().base_table.is_none());
    assert!(writer.options().text_indexes);
    assert_eq!(writer.write_context().data_location, expected_data_location);
    assert!(writer.write_context().commit_writer_schema);
    assert!(writer.write_context().commit_writer_partition_spec);
    assert!(
        writer
            .write_context()
            .writer_schema
            .field_id_by_name("id")
            .is_some()
    );
    Ok(())
}

/// The generic exchange codec restores its session default. A buffered
/// writer must reapply its own target below the sort on the worker.
#[tokio::test]
async fn test_round_trip_iceberg_range_batch_size() -> Result<()> {
    use datafusion::physical_expr::expressions::lit;
    use datafusion::physical_expr::{RangePartitioning, SplitPoint};
    use datafusion::physical_plan::placeholder_row::PlaceholderRowExec;
    use datafusion::physical_plan::repartition::RepartitionExec;
    use datafusion::physical_plan::sorts::sort::SortExec;

    // Send four one-row batches to the same output.
    let source = PlaceholderRowExec::new(Arc::new(Schema::empty())).with_partitions(4);
    let input = ProjectionExec::try_new(vec![(lit(7_i64), "id".to_string())], Arc::new(source))?;
    let order = LexOrdering::new([PhysicalSortExpr::new_default(Arc::new(Column::new(
        "id", 0,
    )))])
    .ok_or_else(|| plan_datafusion_err!("expected range ordering"))?;
    let range = RangePartitioning::try_new(
        order.clone(),
        vec![SplitPoint::new(vec![ScalarValue::from(10_i64)])],
    )?;
    let exchange = RepartitionExec::try_new(Arc::new(input), Partitioning::Range(range))?;
    let sort = SortExec::new(order, Arc::new(exchange)).with_preserve_partitioning(true);
    let url =
        Url::parse("file:///tmp/iceberg-codec-range/").map_err(|e| plan_datafusion_err!("{e}"))?;
    let options = IcebergWriterExecOptions {
        range_batch_rows: Some(2),
        ..Default::default()
    };
    let context = lakeserve_iceberg::physical_plan::prepare_iceberg_write_context(
        &url,
        None,
        &options,
        &[],
        &PhysicalSinkMode::Append,
        sort.schema().as_ref(),
    )?;
    let writer = IcebergWriterExec::new(
        Arc::new(sort),
        url,
        vec![],
        PhysicalSinkMode::Append,
        false,
        options,
        context,
    )?;

    let codec = RemoteExecutionCodec;
    let bytes = try_encode_physical_plan(&codec, Arc::new(writer))?;
    let ctx = Arc::new(TaskContext::default());
    let decoded = try_decode_physical_plan(&ctx, &codec, &bytes)?;
    let sort = decoded.children()[0]
        .downcast_ref::<SortExec>()
        .ok_or_else(|| plan_datafusion_err!("expected sort below the writer"))?;
    let batches = datafusion::physical_plan::collect(Arc::clone(sort.input()), ctx).await?;
    assert_eq!(
        batches
            .iter()
            .map(RecordBatch::num_rows)
            .collect::<Vec<_>>(),
        [2, 2]
    );
    Ok(())
}

#[test]
fn test_round_trip_iceberg_copy_on_write_mode() -> Result<()> {
    use datafusion::arrow::datatypes::{DataType, Field};
    use datafusion::physical_plan::empty::EmptyExec;
    use lakeserve_iceberg::physical_plan::IcebergBaseWriteContext;
    use lakeserve_iceberg::physical_plan::write_requirements::{
        WriteDistribution, WriteKey, WriteRequirements,
    };
    use lakeserve_iceberg::spec::FormatVersion;
    use lakeserve_source::datasource::{MERGE_FILE_COLUMN, OPERATION_COLUMN, RowLevelWriteMode};

    let data_schema = Schema::new(vec![Field::new("id", DataType::Int64, true)]);
    let input_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new(MERGE_FILE_COLUMN, DataType::Utf8, true),
        Field::new(OPERATION_COLUMN, DataType::Int32, false),
    ]));
    let table_url = Url::parse("file:///tmp/iceberg-cow-codec/")
        .map_err(|error| plan_datafusion_err!("{error}"))?;
    let requirements = WriteRequirements {
        distribution: WriteDistribution::Clustered(vec![WriteKey::File]),
        ordering: vec![],
        fanout: true,
    };
    let options = IcebergWriterExecOptions {
        requirements: requirements.clone(),
        ..Default::default()
    };
    let mut write_context = lakeserve_iceberg::physical_plan::prepare_iceberg_write_context(
        &table_url,
        None,
        &options,
        &[],
        &PhysicalSinkMode::Append,
        &data_schema,
    )?;
    write_context.base_table = Some(IcebergBaseWriteContext {
        format_version: FormatVersion::V2,
        partition_specs: vec![],
        default_spec_id: 0,
        properties: Default::default(),
        last_column_id: 1,
        current_schema_id: 0,
        last_partition_id: 999,
        current_snapshot_id: Some(42),
        branch: Default::default(),
    });
    write_context.operation = Some(lakeserve_iceberg::operation_metrics::IcebergOperation::Merge);
    let plan = Arc::new(IcebergWriterExec::new_copy_on_write(
        Arc::new(EmptyExec::new(input_schema)),
        table_url,
        vec![],
        options,
        write_context,
    )?);
    let codec = RemoteExecutionCodec;
    let bytes = try_encode_physical_plan(&codec, plan)?;
    let decoded = try_decode_physical_plan(&TaskContext::default(), &codec, &bytes)?;
    let writer = decoded
        .downcast_ref::<IcebergWriterExec>()
        .ok_or_else(|| plan_datafusion_err!("decoded plan is not an IcebergWriterExec"))?;
    assert_eq!(
        writer.row_level_mode(),
        Some(RowLevelWriteMode::CopyOnWrite)
    );
    assert_eq!(writer.options().requirements, requirements);
    assert!(matches!(
        writer.distribution(),
        datafusion::physical_expr::Distribution::KeyPartitioned(keys) if keys.len() == 1
    ));
    assert_eq!(
        writer.write_context().operation,
        Some(lakeserve_iceberg::operation_metrics::IcebergOperation::Merge)
    );
    #[expect(deprecated)]
    let rebuilt = Arc::clone(&decoded).with_new_children(vec![Arc::clone(writer.input())])?;
    let rebuilt = rebuilt
        .downcast_ref::<IcebergWriterExec>()
        .ok_or_else(|| plan_datafusion_err!("rebuilt plan is not an IcebergWriterExec"))?;
    assert_eq!(
        rebuilt.write_context().operation,
        writer.write_context().operation
    );
    assert_eq!(
        writer
            .write_context()
            .base_table
            .as_ref()
            .and_then(|base| base.current_snapshot_id),
        Some(42)
    );
    Ok(())
}

#[test]
fn test_round_trip_iceberg_commit_preserves_rewrite_intent() -> Result<()> {
    use datafusion::physical_plan::empty::EmptyExec;
    use lakeserve_iceberg::physical_plan::commit::validation::{
        CommitValidation, ConflictFilter, IsolationLevel,
    };

    for expected_snapshot_id in [None, Some(None), Some(Some(42))] {
        for (kind, dynamic) in [
            (SnapshotUpdateKind::CopyOnWrite, true),
            (SnapshotUpdateKind::RowLevelRewrite, false),
            (SnapshotUpdateKind::Truncate, false),
        ] {
            let input: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(Arc::new(Schema::empty())));
            let plan: Arc<dyn ExecutionPlan> = Arc::new(
                IcebergCommitExec::new(
                    input,
                    Url::parse("file:///tmp/iceberg-commit-codec/")
                        .map_err(|error| plan_datafusion_err!("{error}"))?,
                    None,
                    kind,
                )
                .with_expected_snapshot_id(expected_snapshot_id)
                .with_validation(expected_snapshot_id.map(|snapshot_id| CommitValidation {
                    starting_snapshot_id: snapshot_id,
                    isolation_level: Some(IsolationLevel::Snapshot),
                    filter: ConflictFilter::always_true(),
                    removes_matching_files: dynamic,
                }))
                .with_dynamic_partition_overwrite(dynamic)
                .with_removed_data_file_paths(vec!["data/old.parquet".to_string()]),
            );
            let validation = |plan: &IcebergCommitExec| {
                serde_json::to_value(plan.validation()).map_err(|e| plan_datafusion_err!("{e}"))
            };
            let planned = plan
                .downcast_ref::<IcebergCommitExec>()
                .ok_or_else(|| plan_datafusion_err!("not an IcebergCommitExec"))?;
            let expected_validation = validation(planned)?;
            let planned_snapshot_id = planned.snapshot_id();

            let codec = RemoteExecutionCodec;
            let bytes = try_encode_physical_plan(&codec, plan)?;
            let decoded = try_decode_physical_plan(&TaskContext::default(), &codec, &bytes)?;
            let commit = decoded
                .downcast_ref::<IcebergCommitExec>()
                .ok_or_else(|| plan_datafusion_err!("decoded plan is not an IcebergCommitExec"))?;
            assert_eq!(commit.expected_snapshot_id(), expected_snapshot_id);
            assert_eq!(commit.snapshot_update_kind(), kind);
            assert_eq!(commit.dynamic_partition_overwrite(), dynamic);
            assert_eq!(commit.removed_data_file_paths(), &["data/old.parquet"]);
            assert_eq!(validation(commit)?, expected_validation);
            assert_eq!(commit.snapshot_id(), planned_snapshot_id);
        }
    }
    Ok(())
}

#[test]
fn test_round_trip_iceberg_rewrite_of_data_files() -> Result<()> {
    use datafusion::arrow::datatypes::{DataType, Field};
    use datafusion::physical_plan::empty::EmptyExec;
    use lakeserve_iceberg::physical_plan::commit::validation::{CommitValidation, ConflictFilter};

    let input_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
    let table_url = Url::parse("file:///tmp/iceberg-rewrite-codec/")
        .map_err(|error| plan_datafusion_err!("{error}"))?;
    let options = IcebergWriterExecOptions {
        rewrite_lineage: true,
        target_file_size_bytes: Some(4096),
        ..Default::default()
    };
    let write_context = lakeserve_iceberg::physical_plan::prepare_iceberg_write_context(
        &table_url,
        None,
        &options,
        &[],
        &PhysicalSinkMode::Append,
        input_schema.as_ref(),
    )?;
    for dangling in [false, true] {
        let writer = IcebergWriterExec::new(
            Arc::new(EmptyExec::new(Arc::clone(&input_schema))),
            table_url.clone(),
            vec![],
            PhysicalSinkMode::Append,
            false,
            options.clone(),
            write_context.clone(),
        )?;
        let plan: Arc<dyn ExecutionPlan> = Arc::new(
            IcebergCommitExec::new(
                Arc::new(writer),
                table_url.clone(),
                None,
                SnapshotUpdateKind::RewriteDataFiles,
            )
            .with_branch("audit".to_string().into())
            .with_expected_snapshot_id(Some(Some(42)))
            .with_validation(Some(CommitValidation {
                starting_snapshot_id: Some(42),
                isolation_level: None,
                filter: ConflictFilter::always_true(),
                removes_matching_files: false,
            }))
            .with_removed_data_file_paths(vec!["data/old.parquet".to_string()])
            .with_remove_dangling_deletes(dangling),
        );
        let codec = RemoteExecutionCodec;
        let bytes = try_encode_physical_plan(&codec, plan)?;
        let decoded = try_decode_physical_plan(&TaskContext::default(), &codec, &bytes)?;
        let commit = decoded
            .downcast_ref::<IcebergCommitExec>()
            .ok_or_else(|| plan_datafusion_err!("decoded plan is not an IcebergCommitExec"))?;
        assert_eq!(
            commit.snapshot_update_kind(),
            SnapshotUpdateKind::RewriteDataFiles
        );
        assert_eq!(commit.remove_dangling_deletes(), dangling);
        assert_eq!(commit.branch().name(), "audit");
        assert_eq!(commit.removed_data_file_paths(), &["data/old.parquet"]);
        assert_eq!(
            commit
                .validation()
                .and_then(|validation| validation.starting_snapshot_id),
            Some(42)
        );
        let writer = commit
            .input()
            .downcast_ref::<IcebergWriterExec>()
            .ok_or_else(|| plan_datafusion_err!("decoded input is not an IcebergWriterExec"))?;
        assert!(writer.options().rewrite_lineage);
        assert_eq!(writer.options().target_file_size_bytes, Some(4096));
    }
    Ok(())
}

#[test]
fn test_round_trip_iceberg_commit_preserves_staged_table() -> Result<()> {
    use datafusion::physical_plan::empty::EmptyExec;
    use lakeserve_iceberg::operations::staged::{StagedTable, TableDefinition};
    use lakeserve_iceberg::spec::{NestedField, PrimitiveType, SortOrder, Type};

    let schema = lakeserve_iceberg::spec::Schema::builder()
        .with_fields(vec![Arc::new(NestedField::new(
            1,
            "id",
            Type::Primitive(PrimitiveType::Long),
            false,
        ))])
        .build()
        .map_err(|error| plan_datafusion_err!("{error}"))?;
    let staged = StagedTable::create(TableDefinition {
        location: "file:///tmp/iceberg-staged-codec".to_string(),
        schema,
        partition_by: vec![],
        sort_order: SortOrder::unsorted_order(),
        properties: vec![],
    })?;
    let input: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(Arc::new(Schema::empty())));
    let plan: Arc<dyn ExecutionPlan> = Arc::new(
        IcebergCommitExec::new(
            input,
            Url::parse("file:///tmp/iceberg-staged-codec/")
                .map_err(|error| plan_datafusion_err!("{error}"))?,
            None,
            SnapshotUpdateKind::FastAppend,
        )
        .with_staged_table(Some(staged.clone())),
    );
    let codec = RemoteExecutionCodec;
    let bytes = try_encode_physical_plan(&codec, plan)?;
    let decoded = try_decode_physical_plan(&TaskContext::default(), &codec, &bytes)?;
    let commit = decoded
        .downcast_ref::<IcebergCommitExec>()
        .ok_or_else(|| plan_datafusion_err!("decoded plan is not an IcebergCommitExec"))?;
    let encoded = |table: Option<&StagedTable>| serde_json::to_value(table).ok();
    assert_eq!(encoded(commit.staged_table()), encoded(Some(&staged)));
    Ok(())
}

#[test]
fn test_commit_output_round_trip_and_reconstruction() -> Result<()> {
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::physical_plan::{ChildrenPropertiesMode, ReplaceChildrenOptions};

    let input: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(Arc::new(Schema::empty())));
    let url =
        Url::parse("file:///tmp/command-output-codec/").map_err(|e| plan_datafusion_err!("{e}"))?;
    let codec = RemoteExecutionCodec;
    for output in [CommandOutput::Empty, CommandOutput::Count] {
        let iceberg: Arc<dyn ExecutionPlan> = Arc::new(
            IcebergCommitExec::new(
                input.clone(),
                url.clone(),
                None,
                SnapshotUpdateKind::RowDelta,
            )
            .with_output(output),
        );
        let rebuilt = iceberg.replace_children(
            vec![input.clone()],
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )?;
        let bytes = try_encode_physical_plan(&codec, rebuilt)?;
        let decoded = try_decode_physical_plan(&TaskContext::default(), &codec, &bytes)?;
        assert_eq!(decoded.schema(), output.schema());
        assert_eq!(
            decoded
                .downcast_ref::<IcebergCommitExec>()
                .ok_or_else(|| plan_datafusion_err!("expected Iceberg commit"))?
                .output(),
            output
        );
    }
    assert!(RemoteExecutionCodec::try_decode_command_output(0).is_err());
    assert!(RemoteExecutionCodec::try_decode_command_output(99).is_err());
    Ok(())
}

#[test]
fn test_round_trip_iceberg_equality_delete_writer_preserves_write_context() -> Result<()> {
    use datafusion::arrow::datatypes::{DataType, Field};
    use datafusion::physical_plan::empty::EmptyExec;
    use lakeserve_iceberg::IcebergBaseWriteContext;
    use lakeserve_iceberg::spec::FormatVersion;

    let input_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
    let table_url = Url::parse("file:///tmp/iceberg-equality-codec-context/")
        .map_err(|error| plan_datafusion_err!("{error}"))?;
    let options = IcebergWriterExecOptions::default();
    let mut write_context = lakeserve_iceberg::physical_plan::prepare_iceberg_write_context(
        &table_url,
        None,
        &options,
        &[],
        &PhysicalSinkMode::Append,
        input_schema.as_ref(),
    )?;
    let writer_partition_spec = write_context
        .writer_partition_spec
        .clone()
        .ok_or_else(|| plan_datafusion_err!("missing writer partition spec"))?;
    write_context.base_table = Some(IcebergBaseWriteContext {
        format_version: FormatVersion::V2,
        partition_specs: vec![writer_partition_spec],
        default_spec_id: 0,
        properties: HashMap::new(),
        last_column_id: 1,
        current_schema_id: 0,
        last_partition_id: 999,
        current_snapshot_id: Some(7),
        branch: Default::default(),
    });
    write_context.commit_writer_schema = false;
    write_context.commit_writer_partition_spec = false;
    let plan: Arc<dyn ExecutionPlan> = Arc::new(IcebergEqualityDeleteWriterExec::new(
        Arc::new(EmptyExec::new(input_schema)),
        table_url,
        vec![],
        None,
        None,
        write_context,
        None,
    )?);

    let codec = RemoteExecutionCodec;
    let bytes = try_encode_physical_plan(&codec, plan)?;
    let decoded = try_decode_physical_plan(&TaskContext::default(), &codec, &bytes)?;
    let writer = decoded
        .downcast_ref::<IcebergEqualityDeleteWriterExec>()
        .ok_or_else(|| {
            plan_datafusion_err!("decoded plan is not an IcebergEqualityDeleteWriterExec")
        })?;

    let base_table = writer
        .write_context()
        .base_table
        .as_ref()
        .ok_or_else(|| plan_datafusion_err!("missing decoded base table context"))?;
    assert_eq!(base_table.current_snapshot_id, Some(7));
    assert!(!writer.write_context().commit_writer_schema);
    assert!(!writer.write_context().commit_writer_partition_spec);
    assert_eq!(
        writer.write_context().data_location,
        "file:///tmp/iceberg-equality-codec-context/data/"
    );
    Ok(())
}

#[test]
fn test_decode_iceberg_writer_rejects_missing_write_context() -> Result<()> {
    use datafusion::arrow::datatypes::{DataType, Field};
    use datafusion::physical_plan::empty::EmptyExec;

    use crate::proto::converter::RemotePhysicalProtoConverter;

    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
    let codec = RemoteExecutionCodec;
    let input = try_encode_physical_plan(&codec, Arc::new(EmptyExec::new(schema)))?;
    let sink_mode = codec.try_encode_physical_sink_mode(&PhysicalSinkMode::Append)?;
    let node = ExtendedPhysicalPlanNode {
        node_kind: Some(NodeKind::IcebergWriter(r#gen::IcebergWriterExecNode {
            input,
            table_url: "file:///tmp/missing-iceberg-context/".to_string(),
            partition_columns: vec![],
            sink_mode: Some(sink_mode),
            table_exists: false,
            options: String::new(),
            lakehouse_table_json: String::new(),
            row_level_mode: None,
            write_context_json: String::new(),
        })),
    };

    let converter = RemotePhysicalProtoConverter::default();
    let error = match codec.try_decode(
        &node.encode_to_vec(),
        &[],
        &TaskContext::default(),
        &converter,
    ) {
        Ok(_) => return plan_err!("missing Iceberg write context should be rejected"),
        Err(error) => error,
    };
    assert!(error.to_string().contains("Missing write_context"));
    Ok(())
}

#[test]
fn test_struct_field_matching_proto_round_trip_and_default() -> Result<()> {
    for mode in [StructFieldMatching::Name, StructFieldMatching::FieldId] {
        let encoded = RemoteExecutionCodec::try_encode_struct_field_matching(mode);
        assert_eq!(
            RemoteExecutionCodec::try_decode_struct_field_matching(encoded)?,
            mode
        );
    }

    assert_eq!(
        RemoteExecutionCodec::try_decode_struct_field_matching(
            r#gen::CastColumnExprNode::default().struct_field_matching,
        )?,
        StructFieldMatching::Name
    );
    assert!(RemoteExecutionCodec::try_decode_struct_field_matching(i32::MAX).is_err());

    for mode in [
        SchemaEvolutionTimezoneMode::Strict,
        SchemaEvolutionTimezoneMode::Relaxed,
    ] {
        let encoded = RemoteExecutionCodec::try_encode_schema_evolution_timezone_mode(mode);
        assert_eq!(
            RemoteExecutionCodec::try_decode_schema_evolution_timezone_mode(encoded)?,
            mode
        );
    }
    assert!(RemoteExecutionCodec::try_decode_schema_evolution_timezone_mode(i32::MAX).is_err());
    Ok(())
}

#[test]
fn test_parquet_codec_probe_preserves_schema_evolution_modes() -> Result<()> {
    let table_schema = Arc::new(Schema::new(vec![Field::new(
        "value",
        DataType::Int64,
        true,
    )]));

    for matching in [StructFieldMatching::Name, StructFieldMatching::FieldId] {
        for timezone_mode in [
            SchemaEvolutionTimezoneMode::Strict,
            SchemaEvolutionTimezoneMode::Relaxed,
        ] {
            let adapter_factory = match timezone_mode {
                SchemaEvolutionTimezoneMode::Strict => {
                    SchemaEvolutionPhysicalExprAdapterFactoryWithMatching::new(matching)
                }
                SchemaEvolutionTimezoneMode::Relaxed => {
                    SchemaEvolutionPhysicalExprAdapterFactoryWithMatching::new_relaxed_timezone(
                        matching,
                    )
                }
            };
            let parquet_source = Arc::new(ParquetSource::new(Arc::clone(&table_schema)));
            let file_scan = FileScanConfigBuilder::new(
                datafusion::execution::object_store::ObjectStoreUrl::local_filesystem(),
                parquet_source,
            )
            .with_expr_adapter(Some(Arc::new(adapter_factory)))
            .build();

            assert_eq!(
                RemoteExecutionCodec::parquet_schema_evolution_modes(&file_scan)?,
                (matching, timezone_mode)
            );
        }
    }
    Ok(())
}

/// A Parquet scan with Lakeserve's schema evolution adapter, as every table scan has one, goes to
/// a worker with its adapter: DataFusion refuses to serialize the factory itself, and a scan that
/// does not encode stays on the coordinator.
#[test]
fn test_round_trip_parquet_scan_keeps_its_schema_evolution_adapter() -> Result<()> {
    let table_schema = Arc::new(Schema::new(vec![Field::new(
        "value",
        DataType::Int64,
        true,
    )]));
    let adapter_factory =
        SchemaEvolutionPhysicalExprAdapterFactoryWithMatching::new_relaxed_timezone(
            StructFieldMatching::FieldId,
        );
    let file_scan = FileScanConfigBuilder::new(
        datafusion::execution::object_store::ObjectStoreUrl::local_filesystem(),
        Arc::new(ParquetSource::new(table_schema)),
    )
    .with_expr_adapter(Some(Arc::new(adapter_factory)))
    .build();
    let plan = DataSourceExec::from_data_source(file_scan) as Arc<dyn ExecutionPlan>;
    let codec = RemoteExecutionCodec;

    let bytes = crate::proto::encode_remote_physical_plan(&codec, plan)?;
    let decoded =
        crate::proto::decode_remote_physical_plan(&TaskContext::default(), &codec, &bytes)?;
    let (file_scan, _) = decoded
        .downcast_ref::<DataSourceExec>()
        .and_then(|scan| scan.downcast_to_file_source::<ParquetSource>())
        .ok_or_else(|| plan_datafusion_err!("decoded plan is not a Parquet scan"))?;

    assert_eq!(
        RemoteExecutionCodec::parquet_schema_evolution_modes(file_scan)?,
        (
            StructFieldMatching::FieldId,
            SchemaEvolutionTimezoneMode::Relaxed
        )
    );
    Ok(())
}

#[test]
fn test_round_trip_csv_source_preserves_compression_and_options() -> Result<()> {
    let table_schema = Arc::new(Schema::new(vec![Field::new("value", DataType::Utf8, true)]));
    let csv_options = CsvOptions {
        has_header: Some(false),
        delimiter: b'|',
        quote: b'\'',
        terminator: Some(b';'),
        escape: Some(b'\\'),
        double_quote: Some(false),
        newlines_in_values: Some(true),
        compression_level: Some(7),
        schema_infer_max_rec: Some(123),
        date_format: Some("yyyy-MM-dd".to_string()),
        null_regex: Some("^(NULL|-)$".to_string()),
        comment: Some(b'#'),
        truncated_rows: Some(true),
        ignore_leading_whitespace: Some(true),
        ignore_trailing_whitespace: Some(true),
        ..Default::default()
    };
    let mut expected_options = csv_options.clone();
    expected_options.compression = CompressionTypeVariant::GZIP;
    let source = Arc::new(CsvSource::new(table_schema).with_csv_options(csv_options));
    let file_scan = FileScanConfigBuilder::new(
        datafusion::execution::object_store::ObjectStoreUrl::local_filesystem(),
        source,
    )
    .with_file_compression_type(FileCompressionType::GZIP)
    .build();
    let plan = DataSourceExec::from_data_source(file_scan) as Arc<dyn ExecutionPlan>;
    let codec = RemoteExecutionCodec;

    let bytes = crate::proto::encode_remote_physical_plan(&codec, plan)?;
    let decoded =
        crate::proto::decode_remote_physical_plan(&TaskContext::default(), &codec, &bytes)?;
    let decoded = decoded
        .downcast_ref::<DataSourceExec>()
        .ok_or_else(|| plan_datafusion_err!("decoded plan is not a data source"))?;
    let (file_scan, csv_source) = decoded
        .downcast_to_file_source::<CsvSource>()
        .ok_or_else(|| plan_datafusion_err!("decoded file source is not a CSV source"))?;

    assert_eq!(file_scan.file_compression_type, FileCompressionType::GZIP);
    assert_eq!(csv_source.options(), &expected_options);
    Ok(())
}

#[test]
fn test_round_trip_avro_source_and_sink() -> Result<()> {
    use datafusion::datasource::listing::ListingTableUrl;
    use datafusion::physical_plan::empty::EmptyExec;

    let round_trip = |plan: Arc<dyn ExecutionPlan>| {
        let codec = RemoteExecutionCodec;
        let bytes = crate::proto::encode_remote_physical_plan(&codec, plan)?;
        crate::proto::decode_remote_physical_plan(&TaskContext::default(), &codec, &bytes)
    };
    let json = r#"{"type":"record","name":"r","fields":[{"name":"a","type":"long"}]}"#;
    let schema = AvroSchema::parse(json)?;
    let columns = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]));
    let url = datafusion::execution::object_store::ObjectStoreUrl::local_filesystem();
    for reading in [
        AvroReading {
            schema: None,
            unions: UnionNames::Position,
            matching: Matching::Name,
        },
        AvroReading {
            schema: Some(schema.clone()),
            unions: UnionNames::Type("m_".to_string()),
            matching: Matching::Position,
        },
    ] {
        let source = Arc::new(AvroSource::new(Arc::clone(&columns), reading.clone()));
        let scan = FileScanConfigBuilder::new(url.clone(), source).build();
        let decoded = round_trip(DataSourceExec::from_data_source(scan))?;
        let source = decoded
            .downcast_ref::<DataSourceExec>()
            .and_then(|scan| scan.downcast_to_file_source::<AvroSource>())
            .map(|(_, source)| source.reading().clone());
        assert_eq!(source, Some(reading));
    }

    let config = FileSinkConfig {
        original_url: "file:///t/".to_string(),
        object_store_url: url,
        file_group: Default::default(),
        table_paths: vec![ListingTableUrl::parse("file:///t/")?],
        output_schema: Arc::clone(&columns),
        table_partition_cols: vec![],
        insert_op: datafusion::logical_expr::dml::InsertOp::Append,
        keep_partition_by_columns: false,
        file_extension: "xz.avro".to_string(),
        file_output_mode: Default::default(),
    };
    let sink = AvroSink::try_new(config, schema.clone(), codec("xz")?)?;
    let input = Arc::new(EmptyExec::new(columns));
    let decoded = round_trip(Arc::new(DataSinkExec::new(input, Arc::new(sink), None)))?;
    let sink = decoded
        .downcast_ref::<DataSinkExec>()
        .and_then(|plan| plan.sink().downcast_ref::<AvroSink>())
        .map(|sink| (sink.schema().clone(), codec_name(sink.codec())));
    assert_eq!(sink, Some((schema, "xz")));
    Ok(())
}

#[test]
fn test_remote_plan_round_trip_preserves_task_local_dynamic_filter_state() -> Result<()> {
    use datafusion::physical_expr::expressions::{DynamicFilterPhysicalExpr, lit};
    use datafusion::physical_plan::filter::FilterExec;

    let schema = Arc::new(Schema::new(vec![Field::new(
        "value",
        DataType::Int64,
        false,
    )]));
    let dynamic_filter = Arc::new(DynamicFilterPhysicalExpr::new(
        vec![Arc::new(Column::new("value", 0)) as Arc<dyn PhysicalExpr>],
        lit(true),
    )) as Arc<dyn PhysicalExpr>;
    let parquet_source = Arc::new(
        ParquetSource::new(Arc::clone(&schema)).with_predicate(Arc::clone(&dynamic_filter)),
    );
    let file_scan = FileScanConfigBuilder::new(
        datafusion::execution::object_store::ObjectStoreUrl::local_filesystem(),
        parquet_source,
    )
    .build();
    let scan = DataSourceExec::from_data_source(file_scan) as Arc<dyn ExecutionPlan>;
    let plan =
        Arc::new(FilterExec::try_new(Arc::clone(&dynamic_filter), scan)?) as Arc<dyn ExecutionPlan>;

    let codec = RemoteExecutionCodec;
    let bytes = crate::proto::encode_remote_physical_plan(&codec, plan)?;
    let decoded =
        crate::proto::decode_remote_physical_plan(&TaskContext::default(), &codec, &bytes)?;
    let filter = decoded
        .downcast_ref::<FilterExec>()
        .ok_or_else(|| plan_datafusion_err!("decoded plan is not a filter"))?;
    let scan = filter
        .input()
        .downcast_ref::<DataSourceExec>()
        .ok_or_else(|| plan_datafusion_err!("decoded filter input is not a data source"))?;
    let (_, parquet_source) = scan
        .downcast_to_file_source::<ParquetSource>()
        .ok_or_else(|| plan_datafusion_err!("decoded data source is not Parquet"))?;
    let scan_filter = parquet_source
        .filter()
        .ok_or_else(|| plan_datafusion_err!("decoded Parquet source has no predicate"))?;

    let outer_filter = filter
        .predicate()
        .downcast_ref::<DynamicFilterPhysicalExpr>()
        .ok_or_else(|| plan_datafusion_err!("outer predicate is not a dynamic filter"))?;
    let scan_filter = scan_filter
        .downcast_ref::<DynamicFilterPhysicalExpr>()
        .ok_or_else(|| plan_datafusion_err!("scan predicate is not a dynamic filter"))?;
    assert_eq!(outer_filter.expression_id(), scan_filter.expression_id());

    let generation = scan_filter.snapshot_generation();
    outer_filter.update(lit(false))?;
    assert_eq!(scan_filter.snapshot_generation(), generation + 1);
    assert_eq!(
        format!("{:?}", scan_filter.current()?),
        format!("{:?}", lit(false))
    );
    Ok(())
}

#[test]
fn test_round_trip_schema_evolution_default_preserves_nested_fields() -> Result<()> {
    use datafusion::arrow::array::{Int64Array, ListArray};
    use datafusion::arrow::buffer::OffsetBuffer;
    use lakeserve_common_datafusion::schema_evolution::{
        FIELD_DEFAULT_METADATA_KEY, encode_field_default,
    };

    let element = Arc::new(Field::new("element", DataType::Int64, true).with_metadata(
        HashMap::from([("PARQUET:field_id".to_string(), "2".to_string())]),
    ));
    let array = Arc::new(ListArray::new(
        element.clone(),
        OffsetBuffer::new(vec![0, 2].into()),
        Arc::new(Int64Array::from(vec![7, 9])),
        None,
    ));
    let field = Arc::new(
        Field::new("values", DataType::List(element), true).with_metadata(HashMap::from([(
            FIELD_DEFAULT_METADATA_KEY.to_string(),
            encode_field_default(&ScalarValue::List(array))?,
        )])),
    );
    let expression =
        Arc::new(SchemaEvolutionDefaultExpr::try_new(field.clone())?) as Arc<dyn PhysicalExpr>;
    let schema = Schema::new(vec![Field::new("id", DataType::Int64, true)]);
    let decoded = round_trip_expr(&expression, &schema)?;
    assert_eq!(decoded.return_field(&schema)?, field);
    let batch = RecordBatch::try_new(
        Arc::new(schema),
        vec![Arc::new(Int64Array::from(vec![1, 2]))],
    )?;
    assert_eq!(
        decoded.evaluate(&batch)?.into_array(2)?.to_data(),
        expression.evaluate(&batch)?.into_array(2)?.to_data()
    );
    Ok(())
}

#[test]
fn test_round_trip_parquet_position_deletes() -> Result<()> {
    round_trip_position_deletes(false)?;
    round_trip_position_deletes(true)
}

fn round_trip_position_deletes(required: bool) -> Result<()> {
    use datafusion::arrow::buffer::BooleanBuffer;
    use datafusion::datasource::listing::PartitionedFile;
    use datafusion::datasource::physical_plan::parquet::ParquetRowSelection;
    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion::parquet::arrow::arrow_reader::RowSelection;
    use datafusion::prelude::SessionConfig;
    use lakeserve_common_datafusion::scan::RequiredRowSelection;
    use lakeserve_iceberg::cache::IcebergMetadataCache;
    use lakeserve_iceberg::datasource::equality_deletes::{EqualityDeleteSet, FileEqualityDeletes};

    let config = SessionConfig::new()
        .with_extension(Arc::new(IcebergMetadataCache::new(&Default::default())));
    let ctx = TaskContext::default().with_session_config(config);
    let reader = PositionDeleteReader::try_new(
        ctx.runtime_env().as_ref(),
        ctx.session_config(),
        "file:///tmp/position-deletes/",
    )?;
    let set = r#"{"columns":{"schema":{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"value","required":false,"type":"long"}]},"name_mapping":null,"defaults":{}},"files":[{"path":"e1","size":9,"data_sequence_number":4,"equality_ids":[1]},{"path":"e2","size":8,"data_sequence_number":5,"equality_ids":[1]}]}"#;
    let set = Arc::new(EqualityDeleteSet::try_decode(set)?);
    let deleted = |path: &str, vector: &str| -> Result<PartitionedFile> {
        let delete_files = format!(
            r#"[{{"DeletionVector":{{"path":"{vector}","range":{{"start":4,"end":40}},"cardinality":2}}}}]"#
        );
        let deletes = PositionDeletes::try_decode(reader.clone(), path.to_string(), &delete_files)?;
        let file = PartitionedFile::new(path, 0);
        // The files share a set, and each has deletes of its own in it.
        let files = if path == "b.parquet" {
            vec![0, 1]
        } else {
            vec![1]
        };
        let equality =
            FileEqualityDeletes::try_new(Arc::clone(&set), files, 3, file.object_meta.clone())?;
        let deletes = deletes.with_equality(Some(equality));
        Ok(file.with_extension(deletes.into_extension()))
    };
    let mask = RowSelection::from_boolean_buffer(BooleanBuffer::collect_bool(73, |i| i % 2 == 0));
    let runs = RowSelection::from_consecutive_ranges([0..1, 3..6].into_iter(), 8);
    let select = |mut file: PartitionedFile, rows: &RowSelection| {
        if required {
            file.extensions.insert(RequiredRowSelection::default());
        }
        // Without a required marker the encoder may omit bitmaps.
        file.extensions
            .insert(ParquetRowSelection::new(rows.clone()));
        file
    };
    let schema = Arc::new(Schema::new(vec![Field::new(
        "value",
        DataType::Int64,
        false,
    )]));
    let config = FileScanConfigBuilder::new(
        ObjectStoreUrl::local_filesystem(),
        Arc::new(ParquetSource::new(schema)),
    )
    .with_file_groups(vec![
        FileGroup::new(vec![
            select(PartitionedFile::new("a.parquet", 0), &mask),
            select(deleted("b.parquet", "b.puffin")?, &runs),
        ]),
        FileGroup::new(vec![select(deleted("c.parquet", "c.puffin")?, &mask)]),
    ])
    .build();
    let plan: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(config);
    let codec = RemoteExecutionCodec;
    let bytes = crate::proto::encode_remote_physical_plan(&codec, Arc::clone(&plan))?;
    let decoded = crate::proto::decode_remote_physical_plan(&ctx, &codec, &bytes)?;

    let position_deletes = |plan: &Arc<dyn ExecutionPlan>| -> Result<Vec<_>> {
        let scan = plan
            .downcast_ref::<DataSourceExec>()
            .and_then(|scan| scan.data_source().downcast_ref::<FileScanConfig>())
            .ok_or_else(|| plan_datafusion_err!("the plan is not a file scan"))?;
        scan.file_groups
            .iter()
            .flat_map(FileGroup::iter)
            .map(|file| {
                PositionDeletes::of(file)
                    .map(|deletes| {
                        Ok((
                            deletes.table_url().to_string(),
                            deletes.data_file_path().to_string(),
                            deletes.encode_delete_files()?,
                            deletes
                                .equality()
                                .map(|equality| {
                                    let sequence_number = equality.data_sequence_number();
                                    let files = equality.files().to_vec();
                                    Ok::<_, datafusion::common::DataFusionError>((
                                        equality.set().encode()?,
                                        files,
                                        sequence_number,
                                    ))
                                })
                                .transpose()?,
                        ))
                    })
                    .transpose()
            })
            .collect()
    };
    let expected = position_deletes(&plan)?;
    assert_eq!(
        expected.iter().filter(|deletes| deletes.is_some()).count(),
        2
    );
    assert_eq!(position_deletes(&decoded)?, expected);
    let (scan, _) = lakeserve_common_datafusion::scan::parquet_scan(&decoded)
        .ok_or_else(|| plan_datafusion_err!("expected Parquet scan"))?;
    let selections = scan
        .file_groups
        .iter()
        .flat_map(FileGroup::iter)
        .map(|f| {
            assert_eq!(f.extensions.contains::<RequiredRowSelection>(), required);
            f.extensions
                .get::<ParquetRowSelection>()
                .map(|s| s.selection())
        })
        .collect::<Vec<_>>();
    let bitmap = required.then_some(&mask);
    assert_eq!(selections, [bitmap, Some(&runs), bitmap]);
    Ok(())
}

#[test]
fn test_round_trip_parquet_virtual_row_positions() -> Result<()> {
    use datafusion::datasource::listing::PartitionedFile;
    use datafusion::datasource::physical_plan::FileGroup;
    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion::parquet::arrow::RowNumber;

    let file_schema = Arc::new(Schema::new(vec![Field::new(
        "value",
        DataType::Int64,
        false,
    )]));
    let position =
        Arc::new(Field::new("position", DataType::Int64, false).with_extension_type(RowNumber));
    let table_schema = TableSchema::builder(file_schema.clone())
        .with_table_partition_cols(vec![Arc::new(Field::new("part", DataType::Int32, false))])
        .with_virtual_columns(vec![position.clone()])
        .build();
    let mut file = PartitionedFile::new("unused.parquet", 0);
    file.partition_values = vec![ScalarValue::Int32(Some(3))];
    let config = FileScanConfigBuilder::new(
        ObjectStoreUrl::local_filesystem(),
        Arc::new(ParquetSource::new(table_schema)),
    )
    .with_file_groups(vec![FileGroup::from(vec![file])])
    .with_projection_indices(Some(vec![2, 0, 1]))?
    .build();
    let plan: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(config);
    let codec = RemoteExecutionCodec;
    let bytes = crate::proto::encode_remote_physical_plan(&codec, Arc::clone(&plan))?;
    let decoded =
        crate::proto::decode_remote_physical_plan(&TaskContext::default(), &codec, &bytes)?;
    assert_eq!(decoded.schema(), plan.schema());
    let scan = decoded
        .downcast_ref::<DataSourceExec>()
        .ok_or_else(|| plan_datafusion_err!("decoded plan is not a Parquet scan"))?;
    let config = scan
        .data_source()
        .downcast_ref::<FileScanConfig>()
        .ok_or_else(|| plan_datafusion_err!("decoded source is not a file scan"))?;
    let schema = config.file_source.table_schema();
    assert_eq!(schema.file_schema(), &file_schema);
    assert_eq!(schema.virtual_columns().as_ref(), &[position]);
    assert_eq!(schema.table_partition_cols()[0].name(), "part");
    assert_eq!(
        config.file_groups[0].files()[0].partition_values,
        vec![ScalarValue::Int32(Some(3))]
    );
    let converter = crate::proto::converter::RemotePhysicalProtoConverter::default();
    let mut bytes = Vec::new();
    let remote = Arc::new(RemoteDataSourceExec::new(
        plan.downcast_ref::<DataSourceExec>()
            .ok_or_else(|| plan_datafusion_err!("original plan is not a Parquet scan"))?,
    ));
    codec.try_encode(remote, &mut bytes, &converter)?;
    let mut node = try_decode_message::<ExtendedPhysicalPlanNode>(&bytes)?;
    let Some(NodeKind::Parquet(parquet)) = node.node_kind.as_mut() else {
        return plan_err!("Expected Parquet codec node");
    };
    parquet
        .virtual_columns
        .push(parquet.virtual_columns[0].clone());
    assert!(
        codec
            .try_decode(
                &node.encode_to_vec(),
                &[],
                &TaskContext::default(),
                &converter
            )
            .is_err()
    );
    Ok(())
}

#[test]
fn test_round_trip_parquet_adaptive_row_filters() -> Result<()> {
    use datafusion::execution::object_store::ObjectStoreUrl;

    let schema = Arc::new(Schema::new(vec![Field::new(
        "value",
        DataType::Int64,
        false,
    )]));
    let mut options = TableParquetOptions::default();
    options.global.adaptive_row_filters = true;
    let source = ParquetSource::new(schema).with_table_parquet_options(options);
    let config =
        FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), Arc::new(source)).build();
    let plan: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(config);
    let codec = RemoteExecutionCodec;
    let bytes = crate::proto::encode_remote_physical_plan(&codec, plan)?;
    let decoded =
        crate::proto::decode_remote_physical_plan(&TaskContext::default(), &codec, &bytes)?;
    let (_, source) = lakeserve_common_datafusion::scan::parquet_scan(&decoded)
        .ok_or_else(|| plan_datafusion_err!("decoded plan is not a Parquet scan"))?;
    assert!(source.adaptive_row_filters());
    Ok(())
}

/// The readers of a worker's scan are given the size hint of the scan's options, so that they
/// read a file's footer and page index at once.
#[tokio::test]
async fn test_worker_parquet_readers_get_the_metadata_size_hint() -> Result<()> {
    use std::sync::Mutex;

    use datafusion::datasource::listing::PartitionedFile;
    use datafusion::datasource::physical_plan::ParquetFileReaderFactory;
    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion::parquet::arrow::async_reader::AsyncFileReader;
    use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
    use datafusion::prelude::SessionConfig;
    use futures::TryStreamExt;
    use lakeserve_common_datafusion::scan::ParquetReaderFactoryProvider;

    /// Notes the hint of each reader it is asked for, and creates none.
    #[derive(Debug, Default)]
    struct Hints(Mutex<Vec<Option<usize>>>);

    impl ParquetFileReaderFactory for Hints {
        fn create_reader(
            &self,
            _partition_index: usize,
            _file: PartitionedFile,
            metadata_size_hint: Option<usize>,
            _metrics: &ExecutionPlanMetricsSet,
        ) -> Result<Box<dyn AsyncFileReader + Send>> {
            if let Ok(mut hints) = self.0.lock() {
                hints.push(metadata_size_hint);
            }
            plan_err!("no reader")
        }
    }

    let url = ObjectStoreUrl::parse("s3://bucket")?;
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, true)]));
    for hint in [Some(4096), None] {
        let mut options = TableParquetOptions::default();
        options.global.metadata_size_hint = hint;
        let source = ParquetSource::new(Arc::clone(&schema)).with_table_parquet_options(options);
        let config = FileScanConfigBuilder::new(url.clone(), Arc::new(source))
            .with_file(PartitionedFile::new("a.parquet", 100_000))
            .build();
        let codec = RemoteExecutionCodec;
        let bytes = crate::proto::encode_remote_physical_plan(
            &codec,
            DataSourceExec::from_data_source(config),
        )?;

        let hints = Arc::new(Hints::default());
        let factory = Arc::clone(&hints);
        let provider = ParquetReaderFactoryProvider {
            create: Arc::new(move |_, _, _| Arc::clone(&factory) as _),
            manages_io: false,
            large_scans: None,
            bytes_in_flight: None,
            read_room: None,
            cached_bytes: None,
            probe_cache: None,
        };
        let worker = TaskContext::default()
            .with_session_config(SessionConfig::new().with_extension(Arc::new(provider)));
        worker.runtime_env().register_object_store(
            url.as_ref(),
            Arc::new(object_store::memory::InMemory::new()),
        );
        let decoded = crate::proto::decode_remote_physical_plan(&worker, &codec, &bytes)?;
        let read = decoded.execute(0, Arc::new(worker))?;
        assert!(read.try_collect::<Vec<_>>().await.is_err());
        assert_eq!(
            hints.0.lock().map(|h| h.clone()).unwrap_or_default(),
            [hint]
        );
    }
    Ok(())
}

/// The summaries of a join's keys that stand in for its filter in a build evaluated after it
/// reach workers with the build's scan.
#[test]
fn test_round_trip_parquet_key_set_predicate() -> Result<()> {
    use datafusion::arrow::array::{ArrayRef, Int64Array};
    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion::physical_expr::utils::split_conjunction;

    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, true)]));
    let keys: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3, 100]));
    let summary = Arc::new(
        KeySummary::try_new(&[keys], 1024)?.ok_or_else(|| plan_datafusion_err!("no summary"))?,
    );
    let key_set: Arc<dyn PhysicalExpr> = Arc::new(KeySetExpr::try_new(
        vec![Arc::new(Column::new("k", 0))],
        vec![Some(Arc::clone(&summary))],
        None,
    )?);
    let source = ParquetSource::new(schema).with_predicate(key_set);
    let config =
        FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), Arc::new(source)).build();
    let plan: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(config);
    let codec = RemoteExecutionCodec;
    let bytes = crate::proto::encode_remote_physical_plan(&codec, plan)?;
    let decoded =
        crate::proto::decode_remote_physical_plan(&TaskContext::default(), &codec, &bytes)?;
    let (_, source) = lakeserve_common_datafusion::scan::parquet_scan(&decoded)
        .ok_or_else(|| plan_datafusion_err!("decoded plan is not a Parquet scan"))?;
    let predicate = source
        .filter()
        .ok_or_else(|| plan_datafusion_err!("no predicate"))?;
    let decoded = split_conjunction(&predicate)
        .into_iter()
        .find_map(|conjunct| conjunct.downcast_ref::<KeySetExpr>().cloned())
        .ok_or_else(|| plan_datafusion_err!("no key set in {predicate}"))?;
    assert_eq!(decoded.summaries(), &[Some(summary)]);
    assert!(decoded.inner().is_none());
    Ok(())
}

/// Workers prune the files of a scan by their statistics as bounds when the scan declares
/// them so (Iceberg's), and only then.
#[test]
fn test_round_trip_parquet_statistics_bounds() -> Result<()> {
    use datafusion::execution::object_store::ObjectStoreUrl;

    for bounds in [false, true] {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Int64,
            false,
        )]));
        let source = ParquetSource::new(schema).with_statistics_bounds(bounds);
        let config =
            FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), Arc::new(source))
                .build();
        let plan: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(config);
        let codec = RemoteExecutionCodec;
        let bytes = crate::proto::encode_remote_physical_plan(&codec, plan)?;
        let decoded =
            crate::proto::decode_remote_physical_plan(&TaskContext::default(), &codec, &bytes)?;
        let (_, source) = lakeserve_common_datafusion::scan::parquet_scan(&decoded)
            .ok_or_else(|| plan_datafusion_err!("decoded plan is not a Parquet scan"))?;
        assert_eq!(source.statistics_bounds(), bounds);
    }
    Ok(())
}

#[test]
fn test_round_trip_iceberg_merge_lineage() -> Result<()> {
    use datafusion::physical_plan::empty::EmptyExec;
    use lakeserve_iceberg::physical_plan::RowLineage;

    for first_row_id in [None, Some(123)] {
        let input = Arc::new(EmptyExec::new(Arc::new(Schema::new(vec![
            Field::new("_row_id", DataType::Int64, true),
            Field::new("_last_updated_sequence_number", DataType::Int64, true),
            Field::new("position", DataType::Int64, false)
                .with_extension_type(datafusion::parquet::arrow::RowNumber),
        ]))));
        let plan = IcebergMergeMetadataExec::try_new(
            input,
            "file:///tmp/data.parquet".to_string(),
            0,
            "[]".to_string(),
            Some("__file".to_string()),
            Some("__position".to_string()),
            Some(RowLineage {
                first_row_id,
                data_sequence_number: 7,
            }),
        )?;
        let codec = RemoteExecutionCodec;
        let bytes = try_encode_physical_plan(&codec, Arc::new(plan))?;
        let decoded = try_decode_physical_plan(&TaskContext::default(), &codec, &bytes)?;
        let decoded = decoded
            .downcast_ref::<IcebergMergeMetadataExec>()
            .ok_or_else(|| plan_datafusion_err!("Expected merge metadata"))?;
        let lineage = decoded
            .row_lineage()
            .ok_or_else(|| plan_datafusion_err!("Missing row lineage"))?;
        assert_eq!(lineage.first_row_id, first_row_id);
        assert_eq!(lineage.data_sequence_number, 7);
    }
    Ok(())
}

#[test]
fn test_round_trip_schema_evolution_cast_preserves_timezone_mode() -> Result<()> {
    let input_field = Arc::new(Field::new(
        "event_time",
        DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
        true,
    ));
    let target_field = Arc::new(Field::new(
        "event_time",
        DataType::Timestamp(
            TimeUnit::Microsecond,
            Some(Arc::from("America/Los_Angeles")),
        ),
        true,
    ));
    let input_schema = Arc::new(Schema::new(vec![Arc::clone(&input_field)]));
    let expression = Arc::new(SchemaEvolutionCastColumnExpr::new_relaxed_timezone(
        Arc::new(Column::new("event_time", 0)),
        input_field,
        target_field,
        None,
        StructFieldMatching::FieldId,
    )) as Arc<dyn PhysicalExpr>;

    let decoded = round_trip_expr(&expression, input_schema.as_ref())?;
    let decoded = decoded
        .downcast_ref::<SchemaEvolutionCastColumnExpr>()
        .ok_or_else(|| plan_datafusion_err!("decoded expression is not a schema cast"))?;

    assert_eq!(decoded.matching(), StructFieldMatching::FieldId);
    assert_eq!(
        decoded.timezone_mode(),
        SchemaEvolutionTimezoneMode::Relaxed
    );
    Ok(())
}

#[test]
fn test_round_trip_iceberg_partition_transform_expr() -> Result<()> {
    use datafusion::arrow::array::TimestampMicrosecondArray;

    let schema = Arc::new(Schema::new(vec![Field::new(
        "event_time",
        DataType::Timestamp(TimeUnit::Microsecond, None),
        true,
    )]));
    let expression = Arc::new(IcebergPartitionTransformExpr::new(
        Arc::new(Column::new("event_time", 0)),
        IcebergTransform::Day,
    )) as Arc<dyn PhysicalExpr>;

    let decoded = round_trip_expr(&expression, schema.as_ref())?;
    let transform = decoded
        .downcast_ref::<IcebergPartitionTransformExpr>()
        .ok_or_else(|| {
            plan_datafusion_err!("decoded expression is not an Iceberg partition transform")
        })?;
    assert_eq!(transform.transform(), IcebergTransform::Day);
    let input = transform
        .input()
        .downcast_ref::<Column>()
        .ok_or_else(|| plan_datafusion_err!("transform input is not a column"))?;
    assert_eq!(input.name(), "event_time");
    assert_eq!(input.index(), 0);
    assert_same_result(
        &expression,
        &decoded,
        schema,
        vec![Arc::new(TimestampMicrosecondArray::from(vec![
            Some(0),
            Some(86_400_000_000),
            None,
        ]))],
    )
}

#[test]
fn test_reject_unknown_iceberg_partition_transform_expr() -> Result<()> {
    let node = ExtendedPhysicalExprNode {
        expr_kind: Some(ExprKind::IcebergPartitionTransform(
            IcebergPartitionTransformExprNode {
                transform: "future-transform".to_string(),
            },
        )),
    };
    let mut buf = Vec::new();
    node.encode(&mut buf)
        .map_err(|error| plan_datafusion_err!("failed to encode test expression: {error}"))?;
    let input = Arc::new(Column::new("value", 0)) as Arc<dyn PhysicalExpr>;
    let schema = Schema::empty();
    let context = UnusedPhysicalExprCodecContext;
    let decode_context = PhysicalExprDecodeCtx::new(&schema, &context);

    assert!(
        RemoteExecutionCodec
            .try_decode_expr(&buf, &[input], &decode_context)
            .is_err()
    );

    let unknown = Arc::new(IcebergPartitionTransformExpr::new(
        Arc::new(Column::new("value", 0)),
        IcebergTransform::Unknown,
    )) as Arc<dyn PhysicalExpr>;
    let encode_context = PhysicalExprEncodeCtx::new(&context);
    assert!(
        RemoteExecutionCodec
            .try_encode_expr(&unknown, &mut Vec::new(), &encode_context)
            .is_err()
    );
    Ok(())
}

#[test]
fn test_round_trip_spark_variant_explode_helper_udf() -> Result<()> {
    let decoded = round_trip_udf(ScalarUDF::from(SparkVariantExplodeUdf::new()))?;

    assert!(
        decoded
            .inner()
            .downcast_ref::<SparkVariantExplodeUdf>()
            .is_some()
    );
    assert_eq!(decoded.name(), "spark_variant_explode");

    Ok(())
}

#[test]
fn test_round_trip_input_file_name_expression_udfs() -> Result<()> {
    let input_file_name = round_trip_udf(ScalarUDF::from(InputFileNameFunc::new()))?;
    downcast_udf::<InputFileNameFunc>(&input_file_name, "InputFileNameFunc")?;

    let block_start = round_trip_udf(ScalarUDF::from(InputFileBlockStartFunc::new()))?;
    downcast_udf::<InputFileBlockStartFunc>(&block_start, "InputFileBlockStartFunc")?;

    let block_length = round_trip_udf(ScalarUDF::from(InputFileBlockLengthFunc::new()))?;
    downcast_udf::<InputFileBlockLengthFunc>(&block_length, "InputFileBlockLengthFunc")?;

    let coalesce = round_trip_udf(ScalarUDF::from(CoalesceFunc::new()))?;
    downcast_udf::<CoalesceFunc>(&coalesce, "CoalesceFunc")?;
    Ok(())
}

#[test]
fn test_round_trip_correlation_cast_udf() -> Result<()> {
    let decoded = round_trip_udf(ScalarUDF::from(CorrelationCast::new()))?;
    downcast_udf::<CorrelationCast>(&decoded, "CorrelationCast")?;
    assert_eq!(decoded.name(), "correlation_cast");
    Ok(())
}

#[test]
fn test_round_trip_mixed_numeric_udfs() -> Result<()> {
    for (operator, name) in [
        (
            datafusion::logical_expr::Operator::Plus,
            "mixed_numeric_add",
        ),
        (
            datafusion::logical_expr::Operator::Minus,
            "mixed_numeric_subtract",
        ),
        (
            datafusion::logical_expr::Operator::Multiply,
            "mixed_numeric_multiply",
        ),
    ] {
        let function = MixedNumeric::new(operator).ok_or_else(|| {
            datafusion::common::internal_datafusion_err!("unsupported arithmetic test operator")
        })?;
        let decoded = round_trip_udf(ScalarUDF::from(function))?;
        downcast_udf::<MixedNumeric>(&decoded, "MixedNumeric")?;
        assert_eq!(decoded.name(), name);
    }
    Ok(())
}

#[test]
fn test_round_trip_checked_arithmetic_udfs() -> Result<()> {
    for (operator, name) in [
        (datafusion::logical_expr::Operator::Plus, "checked_add"),
        (
            datafusion::logical_expr::Operator::Minus,
            "checked_subtract",
        ),
        (
            datafusion::logical_expr::Operator::Multiply,
            "checked_multiply",
        ),
    ] {
        let function = SparkCheckedArithmetic::new(operator).ok_or_else(|| {
            datafusion::common::internal_datafusion_err!("unsupported arithmetic test operator")
        })?;
        let decoded = round_trip_udf(ScalarUDF::from(function))?;
        assert_eq!(decoded.name(), name);
        let decoded = downcast_udf::<SparkCheckedArithmetic>(&decoded, "SparkCheckedArithmetic")?;
        assert_eq!(decoded.operator(), operator);
    }
    Ok(())
}

#[test]
fn test_round_trip_try_arithmetic_udfs() -> Result<()> {
    for (operation, name) in [
        (TryOperation::Add, "try_add"),
        (TryOperation::Subtract, "try_subtract"),
        (TryOperation::Multiply, "try_multiply"),
        (TryOperation::Divide, "try_divide"),
        (TryOperation::Modulo, "try_mod"),
    ] {
        for (new, name) in [
            (SparkTryArithmetic::new as fn(_) -> _, name.to_string()),
            (
                SparkTryArithmetic::interval_operator,
                name.replace("try_", "interval_"),
            ),
        ] {
            let decoded = round_trip_udf(ScalarUDF::from(new(operation)))?;
            assert_eq!(decoded.name(), name);
            let decoded = downcast_udf::<SparkTryArithmetic>(&decoded, "SparkTryArithmetic")?;
            assert_eq!(decoded, &new(operation));
        }
    }
    for is_try in [false, true] {
        let function = SparkTimestampAddInterval::new(is_try);
        let decoded = round_trip_udf(ScalarUDF::from(SparkTimestampAddInterval::new(is_try)))?;
        let decoded =
            downcast_udf::<SparkTimestampAddInterval>(&decoded, "SparkTimestampAddInterval")?;
        assert_eq!(decoded, &function);
    }
    Ok(())
}

#[test]
fn test_round_trip_normalize_float_keys_udf() -> Result<()> {
    let decoded = round_trip_udf(ScalarUDF::from(NormalizeFloatKeys::new()))?;
    downcast_udf::<NormalizeFloatKeys>(&decoded, "NormalizeFloatKeys")?;
    assert_eq!(decoded.name(), "normalize_float_keys");
    Ok(())
}

#[test]
fn test_round_trip_spark_cast_udfs() -> Result<()> {
    for name in [
        "spark_cast",
        "spark_ansi_cast",
        "spark_try_cast",
        "spark_cast_timestamps",
        "spark_ansi_cast_timestamps",
        "spark_try_cast_timestamps",
    ] {
        let cast = SparkCast::from_name(name)
            .ok_or_else(|| datafusion::common::internal_datafusion_err!("no function {name}"))?;
        let decoded = round_trip_udf(cast.udf())?;
        let decoded = downcast_udf::<SparkCast>(&decoded, "SparkCast")?;
        assert_eq!(Some(decoded), SparkCast::from_name(name).as_ref());
    }
    Ok(())
}

#[test]
fn test_round_trip_vector_inner_product_udf() -> Result<()> {
    let decoded = round_trip_udf(ScalarUDF::from(VectorInnerProduct::new()))?;

    assert!(
        decoded
            .inner()
            .downcast_ref::<VectorInnerProduct>()
            .is_some()
    );
    assert_eq!(decoded.name(), "vector_inner_product");

    Ok(())
}

#[test]
fn test_round_trip_vector_cosine_similarity_udf() -> Result<()> {
    let decoded = round_trip_udf(ScalarUDF::from(VectorCosineSimilarity::new()))?;

    assert!(
        decoded
            .inner()
            .downcast_ref::<VectorCosineSimilarity>()
            .is_some()
    );
    assert_eq!(decoded.name(), "vector_cosine_similarity");

    Ok(())
}

#[test]
fn test_round_trip_vector_l2_distance_udf() -> Result<()> {
    let decoded = round_trip_udf(ScalarUDF::from(VectorL2Distance::new()))?;

    assert!(decoded.inner().downcast_ref::<VectorL2Distance>().is_some());
    assert_eq!(decoded.name(), "vector_l2_distance");

    Ok(())
}

#[test]
fn test_round_trip_vector_norm_udf() -> Result<()> {
    let decoded = round_trip_udf(ScalarUDF::from(VectorNorm::new()))?;

    assert!(decoded.inner().downcast_ref::<VectorNorm>().is_some());
    assert_eq!(decoded.name(), "vector_norm");

    Ok(())
}

#[test]
fn test_round_trip_vector_normalize_udf() -> Result<()> {
    let decoded = round_trip_udf(ScalarUDF::from(VectorNormalize::new()))?;

    assert!(decoded.inner().downcast_ref::<VectorNormalize>().is_some());
    assert_eq!(decoded.name(), "vector_normalize");

    Ok(())
}

#[test]
fn test_round_trip_spark_date_part_udf() -> Result<()> {
    let decoded = round_trip_udf(ScalarUDF::from(SparkDatePart::new()))?;

    assert!(decoded.inner().downcast_ref::<SparkDatePart>().is_some());
    assert_eq!(decoded.name(), "date_part");

    Ok(())
}

#[test]
fn test_round_trip_spark_first_last_value_udwf() -> Result<()> {
    let decoded = round_trip_udwf(WindowUDF::from(SparkFirstLastValue::first(true)))?;
    let func = decoded
        .inner()
        .downcast_ref::<SparkFirstLastValue>()
        .ok_or_else(|| plan_datafusion_err!("decoded UDWF is not SparkFirstLastValue"))?;
    assert_eq!(decoded.name(), "first_value");
    assert_eq!(func.kind(), SparkFirstLastValueKind::First);
    assert!(func.ignore_nulls());

    let decoded = round_trip_udwf(WindowUDF::from(SparkFirstLastValue::last(true)))?;
    let func = decoded
        .inner()
        .downcast_ref::<SparkFirstLastValue>()
        .ok_or_else(|| plan_datafusion_err!("decoded UDWF is not SparkFirstLastValue"))?;
    assert_eq!(decoded.name(), "last_value");
    assert_eq!(func.kind(), SparkFirstLastValueKind::Last);
    assert!(func.ignore_nulls());

    Ok(())
}

#[test]
fn test_round_trip_standard_window_udwfs() -> Result<()> {
    let udwfs = [
        cume_dist_udwf(),
        dense_rank_udwf(),
        first_value_udwf(),
        lag_udwf(),
        last_value_udwf(),
        lead_udwf(),
        nth_value_udwf(),
        rank_udwf(),
        row_number_udwf(),
        percent_rank_udwf(),
    ];

    for udwf in udwfs {
        let name = udwf.name().to_string();
        let decoded = round_trip_udwf_arc(udwf)?;
        assert_eq!(decoded.name(), name);
    }

    let decoded = round_trip_udwf(WindowUDF::from(SparkNtile::new()))?;
    assert!(decoded.inner().downcast_ref::<SparkNtile>().is_some());
    let decoded = round_trip_udwf(WindowUDF::from(SparkMergeSessions::new()))?;
    assert!(decoded.inner().is::<SparkMergeSessions>());
    let decoded = round_trip_udf(ScalarUDF::from(SparkSessionWindow::new()))?;
    assert!(decoded.inner().is::<SparkSessionWindow>());

    Ok(())
}

fn round_trip_expr(expr: &Arc<dyn PhysicalExpr>, schema: &Schema) -> Result<Arc<dyn PhysicalExpr>> {
    let codec = RemoteExecutionCodec;
    let bytes = try_encode_physical_expr(&codec, expr)?;
    let ctx = TaskContext::default();
    try_decode_physical_expr(&ctx, &codec, &bytes, schema)
}

fn as_hof(expr: &Arc<dyn PhysicalExpr>) -> Result<&HigherOrderFunctionExpr> {
    expr.downcast_ref::<HigherOrderFunctionExpr>()
        .ok_or_else(|| plan_datafusion_err!("expression is not HigherOrderFunctionExpr"))
}

fn assert_same_result(
    original: &Arc<dyn PhysicalExpr>,
    decoded: &Arc<dyn PhysicalExpr>,
    schema: SchemaRef,
    columns: Vec<ArrayRef>,
) -> Result<()> {
    let batch = RecordBatch::try_new(schema, columns)?;
    let rows = batch.num_rows();
    let original = original.evaluate(&batch)?.into_array(rows)?;
    let decoded = decoded.evaluate(&batch)?.into_array(rows)?;
    assert_eq!(original.to_data(), decoded.to_data());
    Ok(())
}

fn count_hofs(expr: &Arc<dyn PhysicalExpr>) -> Result<usize> {
    let count = std::cell::Cell::new(0usize);
    Arc::clone(expr).apply(|node| {
        if node.is::<HigherOrderFunctionExpr>() {
            count.set(count.get() + 1);
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(count.get())
}

/// Builds a `filter(arr, v -> v > 2)` physical expression over a
/// single `List<Int32>` column "arr", plus the input schema and a sample
/// `[[1, 2, 3]]` list array for evaluation. Shared by the expr- and
/// plan-level distributed roundtrip tests.
fn build_filter() -> Result<(
    Arc<dyn PhysicalExpr>,
    datafusion::arrow::datatypes::SchemaRef,
    datafusion::arrow::array::ListArray,
)> {
    use std::collections::HashMap;

    use datafusion::arrow::array::{Array, Int32Array, ListArray};
    use datafusion::arrow::buffer::OffsetBuffer;
    use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
    use datafusion::common::DFSchema;
    use datafusion::logical_expr::execution_props::ExecutionProps;
    use datafusion::logical_expr::expr::{HigherOrderFunction, LambdaVariable};
    use datafusion::logical_expr::{Expr, HigherOrderUDF, col, lambda, lit};
    use datafusion::physical_expr::create_physical_expr;
    use lakeserve_function::scalar::array::spark_array_filter::SparkArrayFilter;

    let list_field = Arc::new(Field::new_list_field(DataType::Int32, true));
    let list = ListArray::new(
        list_field,
        OffsetBuffer::<i32>::from_lengths(vec![3]),
        Arc::new(Int32Array::from(vec![1, 2, 3])),
        None,
    );

    let schema = Schema::new(vec![Field::new("arr", list.data_type().clone(), true)]);
    let dfschema = DFSchema::from_unqualified_fields(
        vec![Field::new("arr", list.data_type().clone(), true)].into(),
        HashMap::new(),
    )?;

    let body = Expr::LambdaVariable(LambdaVariable::new(
        "v".to_string(),
        Some(Arc::new(Field::new("v", DataType::Int32, true))),
    ))
    .gt(lit(2i32));

    let func = Arc::new(HigherOrderUDF::new_from_impl(SparkArrayFilter::new()));
    let logical = Expr::HigherOrderFunction(HigherOrderFunction::new(
        func,
        vec![col("arr"), lambda(["v"], body)],
    ));
    let physical = create_physical_expr(
        &logical,
        &dfschema,
        &ExecutionProps::new(),
        &PhysicalPlanningContext::default(),
    )?;

    let schema_ref: SchemaRef = Arc::new(schema);
    Ok((physical, schema_ref, list))
}

#[test]
fn test_round_trip_distributed_filter_higher_order_expr() -> Result<()> {
    let (physical, schema_ref, list) = build_filter()?;
    as_hof(&physical)?;

    let decoded = round_trip_expr(&physical, &schema_ref)?;
    as_hof(&decoded)?;
    assert_same_result(&physical, &decoded, schema_ref, vec![Arc::new(list)])
}

#[test]
fn test_round_trip_distributed_map_filter_value_only() -> Result<()> {
    use std::collections::HashMap;

    use datafusion::arrow::array::{Int32Builder, MapBuilder};
    use datafusion::arrow::datatypes::{DataType, Field};
    use datafusion::common::DFSchema;
    use datafusion::logical_expr::execution_props::ExecutionProps;
    use datafusion::logical_expr::expr::{HigherOrderFunction, LambdaVariable};
    use datafusion::logical_expr::{Expr, HigherOrderUDF, col, lambda};
    use datafusion::physical_expr::create_physical_expr;
    use lakeserve_function::scalar::map::spark_map_filter::SparkMapFilter;

    let mut builder = MapBuilder::new(None, Int32Builder::new(), Int32Builder::new());
    builder.keys().append_value(1);
    builder.values().append_null();
    builder.keys().append_value(2);
    builder.values().append_value(20);
    builder.append(true)?;
    let map = builder.finish();

    let fields = vec![Field::new("m", map.data_type().clone(), true)];
    let schema = Arc::new(Schema::new(fields.clone()));
    let dfschema = DFSchema::from_unqualified_fields(fields.into(), HashMap::new())?;
    let value = Expr::LambdaVariable(LambdaVariable::new(
        "v".to_string(),
        Some(Arc::new(Field::new("v", DataType::Int32, true))),
    ));
    let logical = Expr::HigherOrderFunction(HigherOrderFunction::new(
        Arc::new(HigherOrderUDF::new_from_impl(SparkMapFilter::new())),
        vec![col("m"), lambda(["k", "v"], value.is_not_null())],
    ));
    let physical = create_physical_expr(
        &logical,
        &dfschema,
        &ExecutionProps::new(),
        &PhysicalPlanningContext::default(),
    )?;
    let decoded = round_trip_expr(&physical, &schema)?;
    assert_eq!(as_hof(&decoded)?.name(), "map_filter");
    assert_same_result(&physical, &decoded, schema, vec![Arc::new(map)])
}

/// Distributed round-trip for `transform_values(m, (k, v) -> v + 1)` over
/// `{1: NULL, 2: 20}`. Proves the `TransformValues` higher-order UDF kind
/// survives remote encode/decode, including the value type it derives from
/// the lambda rather than from the input map.
#[test]
fn test_round_trip_distributed_transform_values() -> Result<()> {
    use std::collections::HashMap;

    use datafusion::arrow::array::{Int32Builder, MapBuilder};
    use datafusion::arrow::datatypes::{DataType, Field};
    use datafusion::common::DFSchema;
    use datafusion::logical_expr::execution_props::ExecutionProps;
    use datafusion::logical_expr::expr::{HigherOrderFunction, LambdaVariable};
    use datafusion::logical_expr::{Expr, HigherOrderUDF, col, lambda, lit};
    use datafusion::physical_expr::create_physical_expr;
    use lakeserve_function::scalar::map::spark_transform_values::SparkTransformValues;

    let mut builder = MapBuilder::new(None, Int32Builder::new(), Int32Builder::new());
    builder.keys().append_value(1);
    builder.values().append_null();
    builder.keys().append_value(2);
    builder.values().append_value(20);
    builder.append(true)?;
    let map = builder.finish();

    let fields = vec![Field::new("m", map.data_type().clone(), true)];
    let schema = Arc::new(Schema::new(fields.clone()));
    let dfschema = DFSchema::from_unqualified_fields(fields.into(), HashMap::new())?;
    let value = Expr::LambdaVariable(LambdaVariable::new(
        "v".to_string(),
        Some(Arc::new(Field::new("v", DataType::Int32, true))),
    ));
    let logical = Expr::HigherOrderFunction(HigherOrderFunction::new(
        Arc::new(HigherOrderUDF::new_from_impl(SparkTransformValues::new())),
        vec![col("m"), lambda(["k", "v"], value + lit(1i32))],
    ));
    let physical = create_physical_expr(
        &logical,
        &dfschema,
        &ExecutionProps::new(),
        &PhysicalPlanningContext::default(),
    )?;
    let decoded = round_trip_expr(&physical, &schema)?;
    assert_eq!(as_hof(&decoded)?.name(), "transform_values");
    assert_same_result(&physical, &decoded, schema, vec![Arc::new(map)])
}

/// Distributed round-trip for `transform_keys(m, (k, v) -> k + 1)` over
/// `{1: 10, 2: 20}`. Proves the `TransformKeys` higher-order UDF kind
/// survives remote encode/decode, carrying the duplicate-key policy the
/// planner resolved from the session config.
#[test]
fn test_round_trip_distributed_transform_keys() -> Result<()> {
    use std::collections::HashMap;

    use datafusion::arrow::array::{Int32Builder, MapBuilder};
    use datafusion::arrow::datatypes::{DataType, Field};
    use datafusion::common::DFSchema;
    use datafusion::logical_expr::execution_props::ExecutionProps;
    use datafusion::logical_expr::expr::{HigherOrderFunction, LambdaVariable};
    use datafusion::logical_expr::{Expr, HigherOrderUDF, col, lambda, lit};
    use datafusion::physical_expr::create_physical_expr;
    use lakeserve_function::scalar::map::spark_transform_keys::SparkTransformKeys;

    for last_value_wins in [false, true] {
        let mut builder = MapBuilder::new(None, Int32Builder::new(), Int32Builder::new());
        builder.keys().append_value(1);
        builder.values().append_value(10);
        builder.keys().append_value(2);
        builder.values().append_value(20);
        builder.append(true)?;
        let map = builder.finish();

        let fields = vec![Field::new("m", map.data_type().clone(), true)];
        let schema = Arc::new(Schema::new(fields.clone()));
        let dfschema = DFSchema::from_unqualified_fields(fields.into(), HashMap::new())?;
        let key = Expr::LambdaVariable(LambdaVariable::new(
            "k".to_string(),
            Some(Arc::new(Field::new("k", DataType::Int32, false))),
        ));
        let logical = Expr::HigherOrderFunction(HigherOrderFunction::new(
            Arc::new(HigherOrderUDF::new_from_impl(SparkTransformKeys::new(
                last_value_wins,
            ))),
            vec![col("m"), lambda(["k", "v"], key + lit(1i32))],
        ));
        let physical = create_physical_expr(
            &logical,
            &dfschema,
            &ExecutionProps::new(),
            &PhysicalPlanningContext::default(),
        )?;
        let decoded = round_trip_expr(&physical, &schema)?;
        assert_eq!(as_hof(&decoded)?.name(), "transform_keys");
        assert_same_result(&physical, &decoded, schema, vec![Arc::new(map)])?;
    }
    Ok(())
}

/// Distributed round-trip for `exists(arr, v -> v > 2)` over `[[1, 2, 3]]`.
/// Proves the `Exists` higher-order UDF kind survives remote encode/decode.
#[test]
fn test_round_trip_distributed_exists_higher_order_expr() -> Result<()> {
    use std::collections::HashMap;

    use datafusion::arrow::array::{Array, Int32Array, ListArray};
    use datafusion::arrow::buffer::OffsetBuffer;
    use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
    use datafusion::common::DFSchema;
    use datafusion::logical_expr::execution_props::ExecutionProps;
    use datafusion::logical_expr::expr::{HigherOrderFunction, LambdaVariable};
    use datafusion::logical_expr::{Expr, HigherOrderUDF, col, lambda, lit};
    use datafusion::physical_expr::create_physical_expr;
    use lakeserve_function::scalar::array::spark_array_exists::SparkArrayExists;

    let list_field = Arc::new(Field::new_list_field(DataType::Int32, true));
    let list = ListArray::new(
        list_field,
        OffsetBuffer::<i32>::from_lengths(vec![3]),
        Arc::new(Int32Array::from(vec![1, 2, 3])),
        None,
    );

    let fields = vec![Field::new("arr", list.data_type().clone(), true)];
    let schema = Schema::new(fields.clone());
    let dfschema = DFSchema::from_unqualified_fields(fields.into(), HashMap::new())?;

    let body = Expr::LambdaVariable(LambdaVariable::new(
        "v".to_string(),
        Some(Arc::new(Field::new("v", DataType::Int32, true))),
    ))
    .gt(lit(2i32));
    let func = Arc::new(HigherOrderUDF::new_from_impl(SparkArrayExists::new()));
    let logical = Expr::HigherOrderFunction(HigherOrderFunction::new(
        func,
        vec![col("arr"), lambda(["v"], body)],
    ));
    let physical = create_physical_expr(
        &logical,
        &dfschema,
        &ExecutionProps::new(),
        &PhysicalPlanningContext::default(),
    )?;

    let schema_ref: SchemaRef = Arc::new(schema);
    as_hof(&physical)?;
    let decoded = round_trip_expr(&physical, &schema_ref)?;
    as_hof(&decoded)?;
    assert_same_result(&physical, &decoded, schema_ref, vec![Arc::new(list)])
}

/// Distributed round-trip for `forall(arr, v -> v > 2)` over `[[1, 2, 3]]`.
/// Proves the `Forall` higher-order UDF kind survives remote encode/decode.
#[test]
fn test_round_trip_distributed_forall_higher_order_expr() -> Result<()> {
    use std::collections::HashMap;

    use datafusion::arrow::array::{Array, Int32Array, ListArray};
    use datafusion::arrow::buffer::OffsetBuffer;
    use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
    use datafusion::common::DFSchema;
    use datafusion::logical_expr::execution_props::ExecutionProps;
    use datafusion::logical_expr::expr::{HigherOrderFunction, LambdaVariable};
    use datafusion::logical_expr::{Expr, HigherOrderUDF, col, lambda, lit};
    use datafusion::physical_expr::create_physical_expr;
    use lakeserve_function::scalar::array::spark_array_forall::SparkArrayForall;

    let list_field = Arc::new(Field::new_list_field(DataType::Int32, true));
    let list = ListArray::new(
        list_field,
        OffsetBuffer::<i32>::from_lengths(vec![3]),
        Arc::new(Int32Array::from(vec![1, 2, 3])),
        None,
    );

    let fields = vec![Field::new("arr", list.data_type().clone(), true)];
    let schema = Schema::new(fields.clone());
    let dfschema = DFSchema::from_unqualified_fields(fields.into(), HashMap::new())?;

    let body = Expr::LambdaVariable(LambdaVariable::new(
        "v".to_string(),
        Some(Arc::new(Field::new("v", DataType::Int32, true))),
    ))
    .gt(lit(2i32));
    let func = Arc::new(HigherOrderUDF::new_from_impl(SparkArrayForall::new()));
    let logical = Expr::HigherOrderFunction(HigherOrderFunction::new(
        func,
        vec![col("arr"), lambda(["v"], body)],
    ));
    let physical = create_physical_expr(
        &logical,
        &dfschema,
        &ExecutionProps::new(),
        &PhysicalPlanningContext::default(),
    )?;

    let schema_ref: SchemaRef = Arc::new(schema);
    as_hof(&physical)?;
    let decoded = round_trip_expr(&physical, &schema_ref)?;
    as_hof(&decoded)?;
    assert_same_result(&physical, &decoded, schema_ref, vec![Arc::new(list)])
}

#[test]
fn test_round_trip_distributed_aggregate_higher_order_expr() -> Result<()> {
    use std::collections::HashMap;

    use datafusion::arrow::array::{Array, Int32Array, ListArray};
    use datafusion::arrow::buffer::OffsetBuffer;
    use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
    use datafusion::common::DFSchema;
    use datafusion::logical_expr::execution_props::ExecutionProps;
    use datafusion::logical_expr::expr::{HigherOrderFunction, LambdaVariable};
    use datafusion::logical_expr::{Expr, HigherOrderUDF, col, lambda, lit};
    use datafusion::physical_expr::create_physical_expr;
    use lakeserve_function::scalar::array::spark_array_aggregate::SparkArrayAggregate;

    let list_field = Arc::new(Field::new_list_field(DataType::Int32, true));
    let list = ListArray::new(
        list_field,
        OffsetBuffer::<i32>::from_lengths(vec![3, 1]),
        Arc::new(Int32Array::from(vec![1, 2, 3, 10])),
        None,
    );

    let fields = vec![Field::new("arr", list.data_type().clone(), true)];
    let schema = Schema::new(fields.clone());
    let dfschema = DFSchema::from_unqualified_fields(fields.into(), HashMap::new())?;

    let acc = Expr::LambdaVariable(LambdaVariable::new(
        "acc".to_string(),
        Some(Arc::new(Field::new("acc", DataType::Int32, true))),
    ));
    let value = Expr::LambdaVariable(LambdaVariable::new(
        "v".to_string(),
        Some(Arc::new(Field::new("v", DataType::Int32, true))),
    ));
    let finish_acc = Expr::LambdaVariable(LambdaVariable::new(
        "acc".to_string(),
        Some(Arc::new(Field::new("acc", DataType::Int32, true))),
    ));

    let func = Arc::new(HigherOrderUDF::new_from_impl(SparkArrayAggregate::new()));
    let logical = Expr::HigherOrderFunction(HigherOrderFunction::new(
        func,
        vec![
            col("arr"),
            lit(0i32),
            lambda(["acc", "v"], acc + value),
            lambda(["acc"], finish_acc),
        ],
    ));
    let physical = create_physical_expr(
        &logical,
        &dfschema,
        &ExecutionProps::new(),
        &PhysicalPlanningContext::default(),
    )?;

    let schema_ref: SchemaRef = Arc::new(schema);
    as_hof(&physical)?;
    let decoded = round_trip_expr(&physical, &schema_ref)?;
    as_hof(&decoded)?;
    assert_same_result(&physical, &decoded, schema_ref, vec![Arc::new(list)])
}

#[test]
fn test_round_trip_distributed_aggregate_element_first() -> Result<()> {
    use std::collections::HashMap;

    use datafusion::arrow::array::{Array, Int32Array, ListArray};
    use datafusion::arrow::buffer::OffsetBuffer;
    use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
    use datafusion::common::DFSchema;
    use datafusion::logical_expr::execution_props::ExecutionProps;
    use datafusion::logical_expr::expr::{HigherOrderFunction, LambdaVariable};
    use datafusion::logical_expr::{Expr, HigherOrderUDF, col, lambda, lit};
    use datafusion::physical_expr::create_physical_expr;
    use lakeserve_function::scalar::array::spark_array_aggregate::SparkArrayAggregate;

    let list_field = Arc::new(Field::new_list_field(DataType::Int32, true));
    let list = ListArray::new(
        list_field,
        OffsetBuffer::<i32>::from_lengths(vec![3, 1]),
        Arc::new(Int32Array::from(vec![1, 2, 3, 10])),
        None,
    );

    let fields = vec![Field::new("arr", list.data_type().clone(), true)];
    let schema = Schema::new(fields.clone());
    let dfschema = DFSchema::from_unqualified_fields(fields.into(), HashMap::new())?;

    let value = Expr::LambdaVariable(LambdaVariable::new(
        "v".to_string(),
        Some(Arc::new(Field::new("v", DataType::Int32, true))),
    ));
    let finish_acc = Expr::LambdaVariable(LambdaVariable::new(
        "acc".to_string(),
        Some(Arc::new(Field::new("acc", DataType::Int32, true))),
    ));

    let func = Arc::new(HigherOrderUDF::new_from_impl(
        SparkArrayAggregate::new_element_first(),
    ));
    let logical = Expr::HigherOrderFunction(HigherOrderFunction::new(
        func,
        vec![
            col("arr"),
            lit(0i32),
            lambda(["v"], value),
            lambda(["acc"], finish_acc),
        ],
    ));
    let physical = create_physical_expr(
        &logical,
        &dfschema,
        &ExecutionProps::new(),
        &PhysicalPlanningContext::default(),
    )?;

    let schema_ref: SchemaRef = Arc::new(schema);
    let decoded = round_trip_expr(&physical, &schema_ref)?;
    let decoded_hof = as_hof(&decoded)?;

    let udf_any = decoded_hof.fun().inner().as_ref() as &dyn std::any::Any;
    let aggregate = udf_any
        .downcast_ref::<SparkArrayAggregate>()
        .ok_or_else(|| plan_datafusion_err!("inner UDF is not a SparkArrayAggregate"))?;
    assert!(aggregate.is_element_first());

    assert_same_result(&physical, &decoded, schema_ref, vec![Arc::new(list)])
}

#[test]
fn test_round_trip_distributed_filter_in_projection_plan() -> Result<()> {
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::physical_plan::projection::ProjectionExec;

    // End-to-end at the plan level: a ProjectionExec carrying the higher-order function
    // must survive remote encode/decode and still evaluate. This exercises the path
    // datafusion-proto uses to serialize a real plan node, not only the bare expression.
    let (physical, schema_ref, list) = build_filter()?;

    let input: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(Arc::clone(&schema_ref)));
    let projection = ProjectionExec::try_new(
        vec![ProjectionExpr {
            expr: Arc::clone(&physical),
            alias: "result".to_string(),
        }],
        input,
    )?;

    let codec = RemoteExecutionCodec;
    let bytes = try_encode_physical_plan(&codec, Arc::new(projection))?;
    let ctx = TaskContext::default();
    let decoded = try_decode_physical_plan(&ctx, &codec, &bytes)?;

    let decoded_proj = decoded
        .downcast_ref::<ProjectionExec>()
        .ok_or_else(|| plan_datafusion_err!("decoded plan is not a ProjectionExec"))?;
    let decoded_expr = &decoded_proj.expr()[0].expr;
    as_hof(decoded_expr)?;

    assert_same_result(&physical, decoded_expr, schema_ref, vec![Arc::new(list)])
}

#[test]
fn test_round_trip_remote_checkpoint_write_plan() -> Result<()> {
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::physical_plan::{ChildrenPropertiesMode, ReplaceChildrenOptions};

    let input_schema = Arc::new(Schema::new(vec![Field::new(
        "logical_name",
        DataType::Int64,
        true,
    )]));
    let storage_schema = Arc::new(Schema::new(vec![Field::new("_c0", DataType::Int64, true)]));
    let ordering = LexOrdering::from([PhysicalSortExpr::new(
        Arc::new(Column::new("logical_name", 0)),
        SortOptions {
            descending: true,
            nulls_first: false,
        },
    )]);
    let required_ordering = vec![Some(ordering.clone().into())];
    let checkpoint = RemoteCheckpointWriteExec::try_new(
        Arc::new(EmptyExec::new(Arc::clone(&input_schema))),
        datafusion::execution::object_store::ObjectStoreUrl::parse("s3://checkpoint-bucket")?,
        object_store::path::Path::from("checkpoints/session/relation"),
        Arc::clone(&storage_schema),
        Some(ordering),
    )?;
    assert_eq!(checkpoint.required_input_ordering(), required_ordering);
    let checkpoint = Arc::new(checkpoint).replace_children(
        vec![Arc::new(EmptyExec::new(input_schema))],
        ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
    )?;
    assert_eq!(checkpoint.required_input_ordering(), required_ordering);
    let codec = RemoteExecutionCodec;

    let bytes = try_encode_physical_plan(&codec, checkpoint)?;
    let decoded = try_decode_physical_plan(&TaskContext::default(), &codec, &bytes)?;
    let decoded = decoded
        .downcast_ref::<RemoteCheckpointWriteExec>()
        .ok_or_else(|| plan_datafusion_err!("decoded plan is not a checkpoint writer"))?;

    assert_eq!(
        decoded.object_store_url().as_str(),
        "s3://checkpoint-bucket/"
    );
    assert_eq!(
        decoded.prefix(),
        &object_store::path::Path::from("checkpoints/session/relation")
    );
    assert_eq!(decoded.storage_schema(), &storage_schema);
    assert_eq!(decoded.input().schema().field(0).name(), "logical_name");
    assert_eq!(decoded.required_input_ordering(), required_ordering);
    assert!(decoded.properties().output_ordering().is_none());
    Ok(())
}

#[test]
fn test_round_trip_remote_checkpoint_commit_plan() -> Result<()> {
    use datafusion::physical_expr::expressions::Column;
    use datafusion::physical_plan::empty::EmptyExec;

    let metadata_schema = Arc::new(Schema::new(vec![Field::new(
        "metadata",
        DataType::Utf8,
        false,
    )]));
    let logical_schema = Arc::new(Schema::new(vec![Field::new(
        "logical_name",
        DataType::Int64,
        true,
    )]));
    let storage_schema = Arc::new(Schema::new(vec![Field::new("_c0", DataType::Int64, true)]));
    let key = Arc::new(Column::new("_c0", 0)) as Arc<dyn PhysicalExpr>;
    let ordering = LexOrdering::new([PhysicalSortExpr::new_default(Arc::clone(&key))])
        .ok_or_else(|| plan_datafusion_err!("expected non-empty checkpoint ordering"))?;
    let checkpoint = RemoteCheckpointCommitExec::new(
        Arc::new(EmptyExec::new(metadata_schema)),
        "relation".to_string(),
        datafusion::execution::object_store::ObjectStoreUrl::parse("s3://checkpoint-bucket")?,
        object_store::path::Path::from("checkpoints/session/relation"),
        Arc::clone(&logical_schema),
        Arc::clone(&storage_schema),
        Partitioning::Hash(vec![key], 4),
        Some(ordering),
    );
    let codec = RemoteExecutionCodec;

    let bytes = try_encode_physical_plan(&codec, Arc::new(checkpoint))?;
    let decoded = try_decode_physical_plan(&TaskContext::default(), &codec, &bytes)?;
    let decoded = decoded
        .downcast_ref::<RemoteCheckpointCommitExec>()
        .ok_or_else(|| plan_datafusion_err!("decoded plan is not a checkpoint commit"))?;

    assert_eq!(decoded.relation_id(), "relation");
    assert_eq!(decoded.logical_schema(), &logical_schema);
    assert_eq!(decoded.storage_schema(), &storage_schema);
    let Partitioning::Hash(expressions, 4) = decoded.checkpoint_partitioning() else {
        return plan_err!("expected checkpoint hash partitioning");
    };
    let partition_column = expressions[0]
        .downcast_ref::<Column>()
        .ok_or_else(|| plan_datafusion_err!("checkpoint hash key is not a column"))?;
    assert_eq!(partition_column.name(), "_c0");
    assert_eq!(partition_column.index(), 0);
    assert!(decoded.checkpoint_ordering().is_some());
    Ok(())
}

#[test]
fn test_round_trip_checkpoint_data_source_partitioning() -> Result<()> {
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::datasource::source::DataSourceExec;
    use datafusion::physical_expr::expressions::Column;
    use datafusion::physical_plan::ExecutionPlanProperties;

    let schema = Arc::new(Schema::new(vec![Field::new("key", DataType::Int64, false)]));
    let source = MemorySourceConfig::try_new(&[vec![], vec![]], Arc::clone(&schema), None)?;
    let key = Arc::new(Column::new("key", 0)) as Arc<dyn PhysicalExpr>;
    let source = Arc::new(CheckpointDataSource::new(
        Arc::new(source),
        Partitioning::Hash(vec![key], 2),
    ));
    let scan = DataSourceExec::new(source);
    let remote_scan = RemoteDataSourceExec::new(&scan);
    let codec = RemoteExecutionCodec;

    let bytes = try_encode_physical_plan(&codec, Arc::new(remote_scan))?;
    let decoded = try_decode_physical_plan(&TaskContext::default(), &codec, &bytes)?;

    assert!(decoded.is::<DataSourceExec>());
    assert!(matches!(
        decoded.output_partitioning(),
        Partitioning::Hash(_, 2)
    ));
    Ok(())
}

#[test]
fn test_range_output_partitioning_round_trip() -> Result<()> {
    use datafusion::physical_expr::{RangePartitioning, SplitPoint};

    use crate::proto::{decode_remote_partitioning, encode_remote_partitioning};

    let schema = Schema::new(vec![Field::new("key", DataType::Int64, false)]);
    let key = Arc::new(Column::new("key", 0)) as Arc<dyn PhysicalExpr>;
    let ordering = LexOrdering::new([PhysicalSortExpr::new_default(key)])
        .ok_or_else(|| plan_datafusion_err!("expected non-empty range ordering"))?;
    let expected = RangePartitioning::try_new(
        ordering,
        vec![
            SplitPoint::new(vec![ScalarValue::Int64(Some(10))]),
            SplitPoint::new(vec![ScalarValue::Int64(Some(20))]),
        ],
    )?;
    let codec = RemoteExecutionCodec;
    let encoded = encode_remote_partitioning(&codec, &Partitioning::Range(expected.clone()))?;
    let actual = decode_remote_partitioning(&TaskContext::default(), &codec, &encoded, &schema)?;
    let Partitioning::Range(actual) = actual else {
        return plan_err!("expected range partitioning, got {actual}");
    };
    assert_eq!(actual, expected);
    Ok(())
}

#[test]
fn test_key_grouped_partitioning_round_trip() -> Result<()> {
    use datafusion::datasource::listing::PartitionedFile;
    use datafusion::datasource::source::DataSourceExec;
    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion::physical_expr::KeyGroupedPartitioning;
    use datafusion::physical_plan::ExecutionPlanProperties;

    use crate::proto::{decode_remote_partitioning, encode_remote_partitioning};

    let schema = Arc::new(Schema::new(vec![Field::new("key", DataType::Int64, true)]));
    let key = Arc::new(Column::new("key", 0)) as Arc<dyn PhysicalExpr>;
    let expected =
        KeyGroupedPartitioning::try_new(vec![key], vec![Arc::from("iceberg.bucket(long)[3]")], 3)?;
    let codec = RemoteExecutionCodec;
    let encoded = encode_remote_partitioning(&codec, &Partitioning::KeyGrouped(expected.clone()))?;
    let actual = decode_remote_partitioning(&TaskContext::default(), &codec, &encoded, &schema)?;
    let Partitioning::KeyGrouped(actual) = actual else {
        return plan_err!("expected key-grouped partitioning, got {actual}");
    };
    assert_eq!(actual, expected);

    // A scan keeps its groups, empty ones included, and declares them on a worker.
    let groups = vec![
        FileGroup::new(vec![PartitionedFile::new("t/0.parquet", 100)]),
        FileGroup::new(vec![]),
        FileGroup::new(vec![PartitionedFile::new("t/2.parquet", 100)]),
    ];
    let config = FileScanConfigBuilder::new(
        ObjectStoreUrl::local_filesystem(),
        Arc::new(ParquetSource::new(Arc::clone(&schema))),
    )
    .with_file_groups(groups)
    .with_output_partitioning(Some(Partitioning::KeyGrouped(expected.clone())))
    .build();
    let scan: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(config);
    let bytes = try_encode_physical_plan(&codec, scan)?;
    let decoded = try_decode_physical_plan(&TaskContext::default(), &codec, &bytes)?;
    let Partitioning::KeyGrouped(actual) = decoded.output_partitioning() else {
        return plan_err!(
            "the scan lost its groups: {}",
            decoded.output_partitioning()
        );
    };
    assert_eq!(actual, &expected);
    let (decoded, _) = lakeserve_common_datafusion::scan::parquet_scan(&decoded)
        .ok_or_else(|| plan_datafusion_err!("expected a Parquet scan"))?;
    let sizes: Vec<usize> = decoded.file_groups.iter().map(FileGroup::len).collect();
    assert_eq!(sizes, [1, 0, 1]);
    Ok(())
}

/// `filter(arr, v -> v > threshold)` where the lambda captures an outer
/// column (`threshold`). Proves the captured `Column(threshold)` and the
/// two-column input schema survive encode/decode.
#[test]
fn test_round_trip_distributed_filter_with_capture() -> Result<()> {
    use std::collections::HashMap;

    use datafusion::arrow::array::{Array, Int32Array, ListArray};
    use datafusion::arrow::buffer::OffsetBuffer;
    use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
    use datafusion::common::DFSchema;
    use datafusion::logical_expr::execution_props::ExecutionProps;
    use datafusion::logical_expr::expr::{HigherOrderFunction, LambdaVariable};
    use datafusion::logical_expr::{Expr, HigherOrderUDF, col, lambda};
    use datafusion::physical_expr::create_physical_expr;
    use lakeserve_function::scalar::array::spark_array_filter::SparkArrayFilter;

    let list_field = Arc::new(Field::new_list_field(DataType::Int32, true));
    let list = ListArray::new(
        list_field,
        OffsetBuffer::<i32>::from_lengths(vec![5]),
        Arc::new(Int32Array::from(vec![1, 2, 3, 4, 5])),
        None,
    );
    let threshold = Int32Array::from(vec![2]);

    let fields = vec![
        Field::new("arr", list.data_type().clone(), true),
        Field::new("threshold", DataType::Int32, true),
    ];
    let schema = Schema::new(fields.clone());
    let dfschema = DFSchema::from_unqualified_fields(fields.into(), HashMap::new())?;

    let v_var = Expr::LambdaVariable(LambdaVariable::new(
        "v".to_string(),
        Some(Arc::new(Field::new("v", DataType::Int32, true))),
    ));
    let body = v_var.gt(col("threshold"));
    let func = Arc::new(HigherOrderUDF::new_from_impl(SparkArrayFilter::new()));
    let logical = Expr::HigherOrderFunction(HigherOrderFunction::new(
        func,
        vec![col("arr"), lambda(["v"], body)],
    ));
    let physical = create_physical_expr(
        &logical,
        &dfschema,
        &ExecutionProps::new(),
        &PhysicalPlanningContext::default(),
    )?;

    let schema_ref: SchemaRef = Arc::new(schema);
    let decoded = round_trip_expr(&physical, &schema_ref)?;
    as_hof(&decoded)?;
    assert_same_result(
        &physical,
        &decoded,
        schema_ref,
        vec![Arc::new(list), Arc::new(threshold)],
    )
}

/// Index-first `filter(arr, i -> i = 0)` built directly from
/// `SparkArrayFilter::new_index_first()`, mirroring the planner rewrite.
/// Proves the `index_first` flag survives encode/decode (otherwise the
/// decoded UDF would rebuild the non-index-first variant).
#[test]
fn test_round_trip_distributed_filter_index_first() -> Result<()> {
    use std::collections::HashMap;

    use datafusion::arrow::array::{Array, Int32Array, ListArray};
    use datafusion::arrow::buffer::OffsetBuffer;
    use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
    use datafusion::common::DFSchema;
    use datafusion::logical_expr::execution_props::ExecutionProps;
    use datafusion::logical_expr::expr::{HigherOrderFunction, LambdaVariable};
    use datafusion::logical_expr::{Expr, HigherOrderUDF, col, lambda, lit};
    use datafusion::physical_expr::create_physical_expr;
    use lakeserve_function::scalar::array::spark_array_filter::SparkArrayFilter;

    let list_field = Arc::new(Field::new_list_field(DataType::Int32, true));
    let list = ListArray::new(
        list_field,
        OffsetBuffer::<i32>::from_lengths(vec![3]),
        Arc::new(Int32Array::from(vec![10, 20, 30])),
        None,
    );

    let fields = vec![Field::new("arr", list.data_type().clone(), true)];
    let schema = Schema::new(fields.clone());
    let dfschema = DFSchema::from_unqualified_fields(fields.into(), HashMap::new())?;

    let i_var = Expr::LambdaVariable(LambdaVariable::new(
        "i".to_string(),
        Some(Arc::new(Field::new("i", DataType::Int32, false))),
    ));
    // (i) -> i = 0, the rewritten index-first predicate.
    let body = i_var.eq(lit(0i32));
    let func = Arc::new(HigherOrderUDF::new_from_impl(
        SparkArrayFilter::new_index_first(),
    ));
    let logical = Expr::HigherOrderFunction(HigherOrderFunction::new(
        func,
        vec![col("arr"), lambda(["i"], body)],
    ));
    let physical = create_physical_expr(
        &logical,
        &dfschema,
        &ExecutionProps::new(),
        &PhysicalPlanningContext::default(),
    )?;

    let schema_ref: SchemaRef = Arc::new(schema);
    let decoded = round_trip_expr(&physical, &schema_ref)?;
    let decoded_hof = as_hof(&decoded)?;

    // Strongest check: the decoded inner UDF is still index-first.
    let udf_any = decoded_hof.fun().inner().as_ref() as &dyn std::any::Any;
    let filter = udf_any
        .downcast_ref::<SparkArrayFilter>()
        .ok_or_else(|| plan_datafusion_err!("inner UDF is not a SparkArrayFilter"))?;
    assert!(filter.is_index_first());

    assert_same_result(&physical, &decoded, schema_ref, vec![Arc::new(list)])
}

/// `array_sort(arr, (l, r) -> case ... end)` round-trips through the remote
/// codec and still sorts.
#[test]
fn test_round_trip_distributed_array_sort_higher_order_expr() -> Result<()> {
    use std::collections::HashMap;

    use datafusion::arrow::array::{Array, Int32Array, ListArray};
    use datafusion::arrow::buffer::OffsetBuffer;
    use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
    use datafusion::common::DFSchema;
    use datafusion::logical_expr::execution_props::ExecutionProps;
    use datafusion::logical_expr::expr::{HigherOrderFunction, LambdaVariable};
    use datafusion::logical_expr::{Case, Expr, HigherOrderUDF, col, lambda, lit};
    use datafusion::physical_expr::create_physical_expr;
    use lakeserve_function::scalar::array::spark_array_sort::SparkArraySort;

    let list_field = Arc::new(Field::new_list_field(DataType::Int32, true));
    let list = ListArray::new(
        list_field,
        OffsetBuffer::<i32>::from_lengths(vec![3]),
        Arc::new(Int32Array::from(vec![5, 6, 1])),
        None,
    );

    let fields = vec![Field::new("arr", list.data_type().clone(), true)];
    let schema = Schema::new(fields.clone());
    let dfschema = DFSchema::from_unqualified_fields(fields.into(), HashMap::new())?;

    let l = Expr::LambdaVariable(LambdaVariable::new(
        "l".to_string(),
        Some(Arc::new(Field::new("l", DataType::Int32, true))),
    ));
    let r = Expr::LambdaVariable(LambdaVariable::new(
        "r".to_string(),
        Some(Arc::new(Field::new("r", DataType::Int32, true))),
    ));
    // (l, r) -> case when l < r then -1 when l > r then 1 else 0 end
    let body = Expr::Case(Case::new(
        None,
        vec![
            (Box::new(l.clone().lt(r.clone())), Box::new(lit(-1i32))),
            (Box::new(l.gt(r)), Box::new(lit(1i32))),
        ],
        Some(Box::new(lit(0i32))),
    ));
    let func = Arc::new(HigherOrderUDF::new_from_impl(SparkArraySort::new()));
    let logical = Expr::HigherOrderFunction(HigherOrderFunction::new(
        func,
        vec![col("arr"), lambda(["l", "r"], body)],
    ));
    let physical = create_physical_expr(
        &logical,
        &dfschema,
        &ExecutionProps::new(),
        &PhysicalPlanningContext::default(),
    )?;
    as_hof(&physical)?;

    let schema_ref: SchemaRef = Arc::new(schema);
    let decoded = round_trip_expr(&physical, &schema_ref)?;
    as_hof(&decoded)?;
    assert_same_result(&physical, &decoded, schema_ref, vec![Arc::new(list)])
}

#[test]
fn test_round_trip_distributed_spark_sequence_lazy_higher_order_expr() -> Result<()> {
    use std::collections::HashMap;

    use datafusion::arrow::array::Int32Array;
    use datafusion::arrow::datatypes::{DataType, Field};
    use datafusion::common::DFSchema;
    use datafusion::logical_expr::execution_props::ExecutionProps;
    use datafusion::logical_expr::expr::HigherOrderFunction;
    use datafusion::logical_expr::{Expr, HigherOrderUDF, col, lambda};
    use datafusion::physical_expr::create_physical_expr;
    use lakeserve_function::scalar::array::spark_sequence::{SparkSequence, SparkSequenceLazy};

    let fields = vec![
        Field::new("start", DataType::Int32, true),
        Field::new("stop", DataType::Int32, true),
    ];
    let schema = Arc::new(Schema::new(fields.clone()));
    let dfschema = DFSchema::from_unqualified_fields(fields.into(), HashMap::new())?;
    let lazy = SparkSequenceLazy::new(SparkSequence::new(Arc::from("America/Los_Angeles"), true));
    let logical = Expr::HigherOrderFunction(HigherOrderFunction::new(
        Arc::new(HigherOrderUDF::new_from_impl(lazy)),
        vec![
            lambda(["unused"], col("start")),
            lambda(["unused"], col("stop")),
        ],
    ));
    let physical = create_physical_expr(
        &logical,
        &dfschema,
        &ExecutionProps::new(),
        &PhysicalPlanningContext::default(),
    )?;
    let decoded = round_trip_expr(&physical, schema.as_ref())?;

    let hof = as_hof(&decoded)?;
    let udf_any = hof.fun().inner().as_ref() as &dyn std::any::Any;
    let sequence = udf_any
        .downcast_ref::<SparkSequenceLazy>()
        .ok_or_else(|| plan_datafusion_err!("decoded HOF should be SparkSequenceLazy"))?;
    assert_eq!(sequence.session_timezone(), "America/Los_Angeles");
    assert!(sequence.ansi_mode());

    assert_same_result(
        &physical,
        &decoded,
        schema,
        vec![
            Arc::new(Int32Array::from(vec![Some(1), None])),
            Arc::new(Int32Array::from(vec![Some(3), Some(3)])),
        ],
    )
}

#[test]
fn test_round_trip_distributed_convert_tz_lazy_higher_order_expr() -> Result<()> {
    use std::collections::HashMap;

    use datafusion::arrow::array::{StringArray, TimestampMicrosecondArray};
    use datafusion::arrow::datatypes::{DataType, Field};
    use datafusion::common::DFSchema;
    use datafusion::logical_expr::execution_props::ExecutionProps;
    use datafusion::logical_expr::expr::HigherOrderFunction;
    use datafusion::logical_expr::{Expr, HigherOrderUDF, col, lambda};
    use datafusion::physical_expr::create_physical_expr;
    use lakeserve_function::scalar::datetime::convert_tz::{ConvertTz, ConvertTzLazy};

    let fields = vec![
        Field::new("source_tz", DataType::Utf8, true),
        Field::new("target_tz", DataType::Utf8, true),
        Field::new(
            "source_ts",
            DataType::Timestamp(TimeUnit::Microsecond, None),
            false,
        ),
    ];
    let schema = Arc::new(Schema::new(fields.clone()));
    let dfschema = DFSchema::from_unqualified_fields(fields.into(), HashMap::new())?;
    let lazy = ConvertTzLazy::new(ConvertTz::new(true).with_null_short_circuit());
    let logical = Expr::HigherOrderFunction(HigherOrderFunction::new(
        Arc::new(HigherOrderUDF::new_from_impl(lazy)),
        vec![
            lambda(["unused"], col("source_tz")),
            lambda(["unused"], col("target_tz")),
            lambda(["unused"], col("source_ts")),
        ],
    ));
    let physical = create_physical_expr(
        &logical,
        &dfschema,
        &ExecutionProps::new(),
        &PhysicalPlanningContext::default(),
    )?;
    let decoded = round_trip_expr(&physical, schema.as_ref())?;

    let hof = as_hof(&decoded)?;
    let udf_any = hof.fun().inner().as_ref() as &dyn std::any::Any;
    let convert_tz = udf_any
        .downcast_ref::<ConvertTzLazy>()
        .ok_or_else(|| plan_datafusion_err!("decoded HOF should be ConvertTzLazy"))?;
    assert!(convert_tz.classic());
    assert!(convert_tz.null_short_circuit());

    assert_same_result(
        &physical,
        &decoded,
        schema,
        vec![
            Arc::new(StringArray::from(vec![Some("UTC"), None])),
            Arc::new(StringArray::from(vec![Some("UTC"), Some("Not/AZone")])),
            Arc::new(TimestampMicrosecondArray::from(vec![Some(0), Some(0)])),
        ],
    )
}

/// A right-only comparator routed to `SparkArraySort::new_swapped()`. Proves
/// the `swapped` flag survives encode/decode.
#[test]
fn test_round_trip_distributed_array_sort_swapped() -> Result<()> {
    use std::collections::HashMap;

    use datafusion::arrow::array::{Array, Int32Array, ListArray};
    use datafusion::arrow::buffer::OffsetBuffer;
    use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
    use datafusion::common::DFSchema;
    use datafusion::logical_expr::execution_props::ExecutionProps;
    use datafusion::logical_expr::expr::{HigherOrderFunction, LambdaVariable};
    use datafusion::logical_expr::{Expr, HigherOrderUDF, col, lambda};
    use datafusion::physical_expr::create_physical_expr;
    use lakeserve_function::scalar::array::spark_array_sort::SparkArraySort;

    let list_field = Arc::new(Field::new_list_field(DataType::Int32, true));
    let list = ListArray::new(
        list_field,
        OffsetBuffer::<i32>::from_lengths(vec![3]),
        Arc::new(Int32Array::from(vec![3, 1, 2])),
        None,
    );

    let fields = vec![Field::new("arr", list.data_type().clone(), true)];
    let schema = Schema::new(fields.clone());
    let dfschema = DFSchema::from_unqualified_fields(fields.into(), HashMap::new())?;

    // The single-parameter lambda `r -> r` fed via the swapped instance.
    let r = Expr::LambdaVariable(LambdaVariable::new(
        "r".to_string(),
        Some(Arc::new(Field::new("r", DataType::Int32, true))),
    ));
    let func = Arc::new(HigherOrderUDF::new_from_impl(SparkArraySort::new_swapped()));
    let logical = Expr::HigherOrderFunction(HigherOrderFunction::new(
        func,
        vec![col("arr"), lambda(["r"], r)],
    ));
    let physical = create_physical_expr(
        &logical,
        &dfschema,
        &ExecutionProps::new(),
        &PhysicalPlanningContext::default(),
    )?;

    let schema_ref: SchemaRef = Arc::new(schema);
    let decoded = round_trip_expr(&physical, &schema_ref)?;
    let decoded_hof = as_hof(&decoded)?;

    // Strongest check: the decoded inner UDF is still swapped.
    let udf_any = decoded_hof.fun().inner().as_ref() as &dyn std::any::Any;
    let sort = udf_any
        .downcast_ref::<SparkArraySort>()
        .ok_or_else(|| plan_datafusion_err!("inner UDF is not a SparkArraySort"))?;
    assert!(sort.is_swapped());

    assert_same_result(&physical, &decoded, schema_ref, vec![Arc::new(list)])
}

#[test]
fn test_round_trip_distributed_filter_binary_index_lambda() -> Result<()> {
    use std::collections::HashMap;

    use datafusion::arrow::array::{Array, Int32Array, ListArray};
    use datafusion::arrow::buffer::OffsetBuffer;
    use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
    use datafusion::common::DFSchema;
    use datafusion::logical_expr::execution_props::ExecutionProps;
    use datafusion::logical_expr::expr::{HigherOrderFunction, LambdaVariable};
    use datafusion::logical_expr::{Expr, HigherOrderUDF, col, lambda, lit};
    use datafusion::physical_expr::create_physical_expr;
    use lakeserve_function::scalar::array::spark_array_filter::SparkArrayFilter;

    let list_field = Arc::new(Field::new_list_field(DataType::Int32, true));
    let list = ListArray::new(
        list_field,
        OffsetBuffer::<i32>::from_lengths(vec![3]),
        Arc::new(Int32Array::from(vec![10, 20, 30])),
        None,
    );

    let fields = vec![Field::new("arr", list.data_type().clone(), true)];
    let schema = Schema::new(fields.clone());
    let dfschema = DFSchema::from_unqualified_fields(fields.into(), HashMap::new())?;

    let x = Expr::LambdaVariable(LambdaVariable::new(
        "x".to_string(),
        Some(Arc::new(Field::new("x", DataType::Int32, true))),
    ));
    let i = Expr::LambdaVariable(LambdaVariable::new(
        "i".to_string(),
        Some(Arc::new(Field::new("i", DataType::Int32, false))),
    ));
    let body = x.gt(lit(0i32)).and(i.gt(lit(0i32)));
    let logical = Expr::HigherOrderFunction(HigherOrderFunction::new(
        Arc::new(HigherOrderUDF::new_from_impl(SparkArrayFilter::new())),
        vec![col("arr"), lambda(["x", "i"], body)],
    ));
    let physical = create_physical_expr(
        &logical,
        &dfschema,
        &ExecutionProps::new(),
        &PhysicalPlanningContext::default(),
    )?;

    let schema_ref: SchemaRef = Arc::new(schema);
    let decoded = round_trip_expr(&physical, &schema_ref)?;
    as_hof(&decoded)?;

    assert_same_result(&physical, &decoded, schema_ref, vec![Arc::new(list)])
}

/// Two nested `filter` HOFs: the inner filter sits in the outer filter's
/// array-argument position, i.e. `filter(filter(arr, x -> x > 1), v -> v >
/// 2)` over a `List<Int32>` column. Because the inner filter is a non-lambda
/// argument of the outer filter, this exercises recursive higher-order
/// expression encode/decode with the base schema. The extended-schema
/// lambda-body branch is covered by
/// `test_round_trip_distributed_filter_nested_in_lambda_body`.
#[test]
fn test_round_trip_distributed_filter_nested() -> Result<()> {
    use std::collections::HashMap;

    use datafusion::arrow::array::{Array, Int32Array, ListArray};
    use datafusion::arrow::buffer::OffsetBuffer;
    use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
    use datafusion::common::DFSchema;
    use datafusion::logical_expr::execution_props::ExecutionProps;
    use datafusion::logical_expr::expr::{HigherOrderFunction, LambdaVariable};
    use datafusion::logical_expr::{Expr, HigherOrderUDF, col, lambda, lit};
    use datafusion::physical_expr::create_physical_expr;
    use lakeserve_function::scalar::array::spark_array_filter::SparkArrayFilter;

    // arr = [[1, 2, 3, 4, 5]] : one row, a single int array.
    let list_field = Arc::new(Field::new_list_field(DataType::Int32, true));
    let list = ListArray::new(
        list_field,
        OffsetBuffer::<i32>::from_lengths(vec![5]),
        Arc::new(Int32Array::from(vec![1, 2, 3, 4, 5])),
        None,
    );

    let fields = vec![Field::new("arr", list.data_type().clone(), true)];
    let schema = Schema::new(fields.clone());
    let dfschema = DFSchema::from_unqualified_fields(fields.into(), HashMap::new())?;

    let x_var = Expr::LambdaVariable(LambdaVariable::new(
        "x".to_string(),
        Some(Arc::new(Field::new("x", DataType::Int32, true))),
    ));
    let v_var = Expr::LambdaVariable(LambdaVariable::new(
        "v".to_string(),
        Some(Arc::new(Field::new("v", DataType::Int32, true))),
    ));

    // Inner filter sits in the outer filter's array-argument position.
    let inner_filter = Expr::HigherOrderFunction(HigherOrderFunction::new(
        Arc::new(HigherOrderUDF::new_from_impl(SparkArrayFilter::new())),
        vec![col("arr"), lambda(["x"], x_var.gt(lit(1i32)))],
    ));
    let logical = Expr::HigherOrderFunction(HigherOrderFunction::new(
        Arc::new(HigherOrderUDF::new_from_impl(SparkArrayFilter::new())),
        vec![inner_filter, lambda(["v"], v_var.gt(lit(2i32)))],
    ));
    let physical = create_physical_expr(
        &logical,
        &dfschema,
        &ExecutionProps::new(),
        &PhysicalPlanningContext::default(),
    )?;

    let schema_ref: SchemaRef = Arc::new(schema);
    let decoded = round_trip_expr(&physical, &schema_ref)?;
    assert!(
        count_hofs(&decoded)? >= 2,
        "expected at least 2 HigherOrderFunctionExpr nodes"
    );
    assert_same_result(&physical, &decoded, schema_ref, vec![Arc::new(list)])
}

/// A `filter` HOF nested inside the outer lambda's body:
/// `filter(arr2d, a -> filter(a, y -> y > 1) IS NOT NULL)` over a single
/// `List<List<Int32>>` column. Because the inner filter appears in the
/// outer lambda's body (not in an array-argument position), this exercises
/// lambda-body decode with the base schema extended by the outer lambda
/// parameter field.
///
/// The outer lambda body uses only natively-serialized exprs (`IS NOT NULL`
/// over the inner filter's list result) so no unregistered scalar UDF is
/// needed.
#[test]
fn test_round_trip_distributed_filter_nested_in_lambda_body() -> Result<()> {
    use std::collections::HashMap;

    use datafusion::arrow::array::{Array, Int32Array, ListArray};
    use datafusion::arrow::buffer::OffsetBuffer;
    use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
    use datafusion::common::DFSchema;
    use datafusion::logical_expr::execution_props::ExecutionProps;
    use datafusion::logical_expr::expr::{HigherOrderFunction, LambdaVariable};
    use datafusion::logical_expr::{Expr, HigherOrderUDF, col, lambda, lit};
    use datafusion::physical_expr::create_physical_expr;
    use lakeserve_function::scalar::array::spark_array_filter::SparkArrayFilter;

    // arr2d = [ [[1, 2], [3]] ] : one outer row holding two inner int
    // arrays, [1, 2] and [3].
    let inner_int_field = Arc::new(Field::new_list_field(DataType::Int32, true));
    let inner_lists = ListArray::new(
        Arc::clone(&inner_int_field),
        OffsetBuffer::<i32>::from_lengths(vec![2, 1]),
        Arc::new(Int32Array::from(vec![1, 2, 3])),
        None,
    );
    let inner_list_dt = inner_lists.data_type().clone();
    let outer_field = Arc::new(Field::new_list_field(inner_list_dt.clone(), true));
    let arr2d = ListArray::new(
        outer_field,
        OffsetBuffer::<i32>::from_lengths(vec![2]),
        Arc::new(inner_lists),
        None,
    );

    let fields = vec![Field::new("arr2d", arr2d.data_type().clone(), true)];
    let schema = Schema::new(fields.clone());
    let dfschema = DFSchema::from_unqualified_fields(fields.into(), HashMap::new())?;

    let filter_udf = || Arc::new(HigherOrderUDF::new_from_impl(SparkArrayFilter::new()));

    // Outer lambda element param `a` is one inner array: List<Int32>.
    let a_var = Expr::LambdaVariable(LambdaVariable::new(
        "a".to_string(),
        Some(Arc::new(Field::new("a", inner_list_dt, true))),
    ));
    // Inner lambda variable `y` ranges over the Int32 elements of `a`.
    let y_var = Expr::LambdaVariable(LambdaVariable::new(
        "y".to_string(),
        Some(Arc::new(Field::new("y", DataType::Int32, true))),
    ));
    // Inner HOF lives inside the outer lambda body.
    let inner = Expr::HigherOrderFunction(HigherOrderFunction::new(
        filter_udf(),
        vec![a_var, lambda(["y"], y_var.gt(lit(1i32)))],
    ));
    let outer = Expr::HigherOrderFunction(HigherOrderFunction::new(
        filter_udf(),
        vec![col("arr2d"), lambda(["a"], inner.is_not_null())],
    ));
    let physical = create_physical_expr(
        &outer,
        &dfschema,
        &ExecutionProps::new(),
        &PhysicalPlanningContext::default(),
    )?;

    let schema_ref: SchemaRef = Arc::new(schema);
    let decoded = round_trip_expr(&physical, &schema_ref)?;
    assert!(
        count_hofs(&decoded)? >= 2,
        "expected at least 2 HigherOrderFunctionExpr nodes"
    );
    assert_same_result(&physical, &decoded, schema_ref, vec![Arc::new(arr2d)])
}

#[test]
fn test_round_trip_spark_decimal_divide_preserves_types() -> Result<()> {
    let udf = SparkDecimalDivide::new((25, 2), (2, 1), true);
    let decoded = round_trip_udf(ScalarUDF::from(udf))?;

    let decoded = downcast_udf::<SparkDecimalDivide>(&decoded, "SparkDecimalDivide")?;
    assert_eq!(decoded.operands(), ((25, 2), (2, 1)));
    assert!(decoded.fail_on_overflow());
    assert_eq!(decoded.result_type(), DataType::Decimal128(30, 6));

    Ok(())
}

fn scalar_reuse_key(udf: &ScalarUDF) -> Fingerprint {
    let mut state = Fingerprinter::part();
    udf.fingerprint_registration(&mut state);
    state.write_hash(udf);
    state.finish()
}

#[test]
fn decimal_reuse_keys_survive_transport_and_distinguish_the_operation() -> Result<()> {
    let divide = |left, right, ansi| SparkDecimalDivide::new(left, right, ansi).into_udf();
    let arithmetic = |op, ansi| SparkDecimalArithmetic::new(op, (38, 2), (17, 1), ansi).into_udf();
    let mut keys = Vec::new();
    for udf in [
        divide((25, 2), (2, 1), true),
        divide((25, 2), (2, 1), false),
        divide((25, 3), (2, 1), true),
        divide((25, 2), (3, 1), true),
        arithmetic(DecimalOperation::Add, true),
        arithmetic(DecimalOperation::Subtract, true),
        arithmetic(DecimalOperation::Multiply, true),
        arithmetic(DecimalOperation::Multiply, false),
    ] {
        let expected = scalar_reuse_key(&udf);
        let decoded = round_trip_udf(udf)?;
        assert_eq!(scalar_reuse_key(&decoded), expected);
        assert!(!keys.contains(&expected));
        keys.push(expected);
    }
    Ok(())
}

#[test]
fn test_round_trip_spark_timestamp_preserves_options() -> Result<()> {
    let udf = SparkTimestamp::try_new(Some(Arc::from("America/Los_Angeles")), true, true)?;
    let decoded = round_trip_udf(ScalarUDF::from(udf))?;

    let decoded = downcast_udf::<SparkTimestamp>(&decoded, "SparkTimestamp")?;
    assert_eq!(decoded.timezone(), Some("America/Los_Angeles"));
    assert!(decoded.is_try());

    Ok(())
}

#[test]
fn string_cast_reuse_keys_survive_transport_and_distinguish_type_and_zone() -> Result<()> {
    let standard = ExtendedScalarUdf {
        udf_kind: Some(UdfKind::Standard(r#gen::StandardUdf {})),
    }
    .encode_to_vec();
    let mut keys = BTreeSet::new();
    for cast in [
        SparkToUtf8::udf,
        SparkToLargeUtf8::udf,
        SparkToUtf8View::udf,
    ] {
        for zone in [None, Some("UTC"), Some("America/Los_Angeles")] {
            let udf = cast(zone.map(Arc::from));
            let expected = scalar_reuse_key(&udf);
            assert!(keys.insert(expected));
            if zone.is_none() {
                let decoded = RemoteExecutionCodec.try_decode_udf(udf.name(), &standard)?;
                assert_eq!(scalar_reuse_key(&decoded), expected);
            }
            let decoded = round_trip_udf(udf)?;
            assert_eq!(scalar_reuse_key(&decoded), expected);
        }
    }
    Ok(())
}

#[test]
fn test_round_trip_spark_to_string_preserves_timezone() -> Result<()> {
    let timezone = Some(Arc::from("Asia/Shanghai"));
    let decoded = round_trip_udf(SparkToUtf8View::udf(timezone.clone()))?;
    let decoded = downcast_udf::<SparkToUtf8View>(&decoded, "SparkToUtf8View")?;
    assert_eq!(decoded.timezone(), timezone.as_ref());

    let decoded = round_trip_udf(SparkToUtf8::udf(None))?;
    let decoded = downcast_udf::<SparkToUtf8>(&decoded, "SparkToUtf8")?;
    assert_eq!(decoded.timezone(), None);

    Ok(())
}

#[test]
fn test_round_trip_spark_date_preserves_options() -> Result<()> {
    let decoded = round_trip_udf(ScalarUDF::from(SparkDate::new(true)))?;

    let decoded = downcast_udf::<SparkDate>(&decoded, "SparkDate")?;
    assert!(decoded.is_try());

    Ok(())
}

#[test]
fn test_round_trip_convert_tz_preserves_null_short_circuit() -> Result<()> {
    let udf = ConvertTz::new(true).with_null_short_circuit();
    let decoded = round_trip_udf(ScalarUDF::from(udf))?;

    let decoded = downcast_udf::<ConvertTz>(&decoded, "ConvertTz")?;
    assert!(decoded.classic());
    assert!(decoded.null_short_circuit());

    Ok(())
}

#[test]
fn test_round_trip_convert_tz_preserves_cast_mode() -> Result<()> {
    let udf = ConvertTz::cast(true).with_output_timezone(Some("America/Los_Angeles".into()));
    let decoded = round_trip_udf(ScalarUDF::from(udf))?;

    let decoded = downcast_udf::<ConvertTz>(&decoded, "ConvertTz")?;
    assert_eq!(decoded.mode(), ConvertTzMode::TryCast);
    assert_eq!(
        decoded.output_timezone().map(|timezone| timezone.as_ref()),
        Some("America/Los_Angeles")
    );

    Ok(())
}

#[test]
fn test_round_trip_spark_unix_timestamp_preserves_options() -> Result<()> {
    let decoded = round_trip_udf(ScalarUDF::from(SparkUnixTimestamp::new(
        Arc::from("America/Los_Angeles"),
        true,
    )))?;

    let decoded = downcast_udf::<SparkUnixTimestamp>(&decoded, "SparkUnixTimestamp")?;
    assert_eq!(decoded.session_timezone(), "America/Los_Angeles");
    assert!(decoded.ansi_mode());

    Ok(())
}

#[test]
fn test_round_trip_spark_sequence_preserves_options() -> Result<()> {
    let decoded = round_trip_udf(ScalarUDF::from(SparkSequence::new(
        Arc::from("America/Los_Angeles"),
        false,
    )))?;

    let decoded = downcast_udf::<SparkSequence>(&decoded, "SparkSequence")?;
    assert_eq!(decoded.session_timezone(), "America/Los_Angeles");
    assert!(!decoded.ansi_mode());

    Ok(())
}

#[test]
fn test_round_trip_spark_sequence_preserves_true_ansi_mode() -> Result<()> {
    let decoded = round_trip_udf(ScalarUDF::from(SparkSequence::new(
        Arc::from("America/Los_Angeles"),
        true,
    )))?;

    let decoded = downcast_udf::<SparkSequence>(&decoded, "SparkSequence")?;
    assert_eq!(decoded.session_timezone(), "America/Los_Angeles");
    assert!(decoded.ansi_mode());

    Ok(())
}

#[test]
fn test_round_trip_spark_date_format_round_trip() -> Result<()> {
    let decoded = round_trip_udf(ScalarUDF::from(SparkDateFormat::new(Arc::from("UTC"))))?;

    assert!(decoded.inner().downcast_ref::<SparkDateFormat>().is_some());
    Ok(())
}

#[test]
fn spark_abs_round_trip_preserves_decimal_mode() -> Result<()> {
    for ansi in [false, true] {
        for compat in [false, true] {
            let decoded = round_trip_udf(ScalarUDF::from(SparkAbs::new(ansi, compat)))?;
            let abs = downcast_udf::<SparkAbs>(&decoded, "SparkAbs")?;
            assert_eq!(abs, &SparkAbs::new(ansi, compat));
        }
    }
    Ok(())
}

#[test]
fn test_round_trip_has_token() -> Result<()> {
    for token in [HasToken::new(), HasToken::prefix(), HasToken::phrase()] {
        let expected = token.mode();
        let name = token.name().to_owned();
        let decoded = round_trip_udf(ScalarUDF::from(token))?;
        assert_eq!(decoded.name(), name);
        assert_eq!(downcast_udf::<HasToken>(&decoded, &name)?.mode(), expected);
    }
    Ok(())
}

#[test]
fn test_round_trip_spark_isnan_standard_udf() -> Result<()> {
    let decoded = round_trip_udf(ScalarUDF::from(SparkIsNan::default()))?;
    assert!(decoded.inner().downcast_ref::<SparkIsNan>().is_some());
    Ok(())
}

#[test]
fn test_round_trip_spark_sqrt_standard_udf() -> Result<()> {
    let decoded = round_trip_udf(ScalarUDF::from(SparkSqrt::new()))?;

    assert!(decoded.inner().downcast_ref::<SparkSqrt>().is_some());
    Ok(())
}

#[test]
fn test_round_trip_with_metadata_standard_udf() -> Result<()> {
    let decoded = round_trip_udf(ScalarUDF::from(WithMetadataFunc::new()))?;

    downcast_udf::<WithMetadataFunc>(&decoded, "WithMetadataFunc")?;
    assert_eq!(decoded.name(), "with_metadata");
    Ok(())
}

#[test]
fn test_round_trip_spark_date_part_standard_udf() -> Result<()> {
    let decoded = round_trip_udf(ScalarUDF::from(SparkDatePart::new()))?;

    assert!(decoded.inner().downcast_ref::<SparkDatePart>().is_some());
    assert_eq!(decoded.name(), "date_part");

    Ok(())
}

#[tokio::test]
async fn test_round_trip_spark_chr_and_regex_semantics() -> Result<()> {
    use datafusion::prelude::{SessionContext, lit};

    let cases = [
        (
            ScalarUDF::from(SparkChr::new()),
            vec![lit(8232i64)],
            ScalarValue::Utf8(Some("(".into())),
        ),
        (
            ScalarUDF::from(SparkRegex::new(SparkRegexKind::Replace)),
            vec![lit("a\r"), lit("^a$"), lit("x")],
            ScalarValue::Utf8View(Some("x\r".into())),
        ),
        (
            ScalarUDF::from(SparkRegex::new(SparkRegexKind::Count)),
            vec![lit("a\r"), lit("^a$")],
            ScalarValue::Int32(Some(1)),
        ),
        (
            ScalarUDF::from(SparkRegex::new(SparkRegexKind::Substr)),
            vec![lit("a\r"), lit("^a$")],
            ScalarValue::Utf8View(Some("a".into())),
        ),
        (
            ScalarUDF::from(SparkRegex::new(SparkRegexKind::Like)),
            vec![lit("a\r"), lit("^a$")],
            ScalarValue::Boolean(Some(true)),
        ),
        (
            ScalarUDF::from(SparkRegex::new(SparkRegexKind::Instr)),
            vec![lit("😀a\r"), lit("a$")],
            ScalarValue::Int32(Some(3)),
        ),
    ];
    let context = SessionContext::new();
    let mut expressions = Vec::new();
    let mut expected_values = Vec::new();
    for (udf, arguments, expected) in cases {
        let name = udf.name().to_owned();
        let signature = udf.signature().clone();
        let decoded = round_trip_udf(udf)?;
        assert_eq!(decoded.name(), name);
        assert_eq!(decoded.signature(), &signature);
        if name == "spark_chr" {
            assert!(decoded.inner().is::<SparkChr>());
        } else {
            assert!(decoded.inner().is::<SparkRegex>());
        }
        expressions.push(decoded.call(arguments).alias(name));
        expected_values.push(expected);
    }
    let batches = context.read_empty()?.select(expressions)?.collect().await?;
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].num_rows(), 1);
    for (index, expected) in expected_values.iter().enumerate() {
        assert_eq!(batches[0].column(index).data_type(), &expected.data_type());
        assert_eq!(
            ScalarValue::try_from_array(batches[0].column(index), 0)?,
            *expected
        );
    }
    Ok(())
}

/// The plan node kinds that `source` names as `NodeKind::<kind>`.
fn node_kinds(source: &str) -> BTreeSet<&str> {
    source
        .split("NodeKind::")
        .skip(1)
        .filter_map(|rest| {
            rest.split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
                .next()
        })
        .collect()
}

/// The decoder's match over node kinds is exhaustive, so every kind has a decode arm; this pins
/// that every kind the encoder writes is one the decoder reads, and the other way round.
#[test]
fn test_encoder_and_decoder_cover_the_same_plan_nodes() {
    let encoded = node_kinds(include_str!("plan_encode.rs"));
    let decoded = node_kinds(include_str!("plan_decode.rs"));
    assert!(encoded.contains("Range") && decoded.contains("Range"));
    assert_eq!(encoded, decoded);
}
