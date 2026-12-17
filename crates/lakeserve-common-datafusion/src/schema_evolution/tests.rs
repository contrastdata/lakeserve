use datafusion::arrow::array::{
    BinaryViewArray, Int64Array, StringArray, TimestampMicrosecondArray, TimestampMillisecondArray,
};
use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer};
use datafusion::arrow::datatypes::TimeUnit;
use parquet_variant_compute::{VariantType, json_to_variant, shred_variant, variant_to_json};

use super::*;

mod nested_field_access;

#[test]
fn columns_are_matched_by_field_id_whatever_their_order_and_names() -> Result<()> {
    let logical = Schema::new(vec![
        field_with_id("a", PARQUET_FIELD_ID_META_KEY, 1),
        field_with_id("b", PARQUET_FIELD_ID_META_KEY, 2),
        field_with_id("c", PARQUET_FIELD_ID_META_KEY, 3),
    ]);
    let physical = Schema::new(vec![
        field_with_id("renamed_b", PARQUET_FIELD_ID_META_KEY, 2),
        field_with_id("a", PARQUET_FIELD_ID_META_KEY, 1),
    ]);
    let (mapping, _) = create_column_mapping(&logical, &physical, StructFieldMatching::FieldId)?;
    assert_eq!(mapping, vec![Some(1), Some(0), None]);
    let duplicated = Schema::new(vec![
        field_with_id("a", PARQUET_FIELD_ID_META_KEY, 1),
        field_with_id("a2", PARQUET_FIELD_ID_META_KEY, 1),
    ]);
    assert!(create_column_mapping(&logical, &duplicated, StructFieldMatching::FieldId).is_err());
    Ok(())
}

#[test]
fn explicit_aliases_match_unidentified_fields_only() -> Result<()> {
    let field = Field::new("reserved", DataType::Utf8, true).with_metadata(
        std::collections::HashMap::from([(
            FIELD_ALIASES_METADATA_KEY.to_string(),
            "[\"reserved\"]".to_string(),
        )]),
    );
    let plain = vec![Arc::new(Field::new("reserved", DataType::Utf8, true))];
    assert!(find_matching_struct_field(&plain, &field, StructFieldMatching::FieldId)?.is_some());
    let reused = vec![field_with_id("reserved", PARQUET_FIELD_ID_META_KEY, 1)];
    assert!(find_matching_struct_field(&reused, &field, StructFieldMatching::FieldId)?.is_none());
    let unaliased = Field::new("reserved", DataType::Utf8, true);
    assert!(
        find_matching_struct_field(&plain, &unaliased, StructFieldMatching::FieldId)?.is_none()
    );
    assert!(
        find_matching_struct_field(
            &[plain[0].clone(), plain[0].clone()],
            &field,
            StructFieldMatching::FieldId
        )
        .is_err()
    );
    Ok(())
}

#[test]
fn missing_defaults_and_aliases_preserve_field_identity() -> Result<()> {
    let mut metadata = std::collections::HashMap::from([
        (PARQUET_FIELD_ID_META_KEY.to_string(), "1".to_string()),
        (
            FIELD_ALIASES_METADATA_KEY.to_string(),
            "[\"legacy\"]".to_string(),
        ),
        (
            FIELD_DEFAULT_METADATA_KEY.to_string(),
            encode_field_default(&ScalarValue::Int64(Some(42)))?,
        ),
    ]);
    let logical = Arc::new(Schema::new(vec![
        Field::new("current", DataType::Int64, false).with_metadata(metadata.clone()),
    ]));
    let legacy = Arc::new(Schema::new(vec![Field::new(
        "legacy",
        DataType::Int64,
        true,
    )]));
    let adapter = create_schema_evolution_adapter(
        logical.clone(),
        legacy,
        StructFieldMatching::FieldId,
        SchemaEvolutionTimezoneMode::Strict,
    )?;
    assert!(
        adapter
            .rewrite(Arc::new(Column::new("current", 0)))?
            .downcast_ref::<Column>()
            .is_some()
    );
    let identified = Arc::new(Schema::new(vec![
        Arc::new(Field::new("legacy", DataType::Int64, true)),
        field_with_id("renamed", PARQUET_FIELD_ID_META_KEY, 1),
    ]));
    let adapter = create_schema_evolution_adapter(
        logical.clone(),
        identified,
        StructFieldMatching::FieldId,
        SchemaEvolutionTimezoneMode::Strict,
    )?;
    assert_eq!(
        adapter
            .rewrite(Arc::new(Column::new("current", 0)))?
            .downcast_ref::<Column>()
            .unwrap()
            .index(),
        1
    );
    let reused = Arc::new(Schema::new(vec![field_with_id(
        "legacy",
        PARQUET_FIELD_ID_META_KEY,
        2,
    )]));
    let adapter = create_schema_evolution_adapter(
        logical,
        reused,
        StructFieldMatching::FieldId,
        SchemaEvolutionTimezoneMode::Strict,
    )?;
    assert_eq!(
        adapter
            .rewrite(Arc::new(Column::new("current", 0)))?
            .downcast_ref::<Literal>()
            .unwrap()
            .value(),
        &ScalarValue::Int64(Some(42))
    );
    metadata.remove(FIELD_DEFAULT_METADATA_KEY);
    let required = Arc::new(Schema::new(vec![
        Field::new("current", DataType::Int64, false).with_metadata(metadata),
    ]));
    let adapter = create_schema_evolution_adapter(
        required,
        Arc::new(Schema::empty()),
        StructFieldMatching::FieldId,
        SchemaEvolutionTimezoneMode::Strict,
    )?;
    assert!(
        adapter
            .rewrite(Arc::new(Column::new("current", 0)))
            .is_err()
    );
    Ok(())
}

#[test]
fn list_default_projection_preserves_element_metadata() -> Result<()> {
    let element = field_with_id("item", PARQUET_FIELD_ID_META_KEY, 2);
    let values = Arc::new(Int64Array::from(vec![7, 9])) as ArrayRef;
    let array = Arc::new(ListArray::new(
        element.clone(),
        OffsetBuffer::new(vec![0i32, 2].into()),
        values,
        None,
    ));
    let default = ScalarValue::List(array);
    let target = Field::new("values", DataType::List(element), true).with_metadata(
        std::collections::HashMap::from([
            (PARQUET_FIELD_ID_META_KEY.to_string(), "1".to_string()),
            (
                FIELD_DEFAULT_METADATA_KEY.to_string(),
                encode_field_default(&default)?,
            ),
        ]),
    );
    let logical = Arc::new(Schema::new(vec![target.clone()]));
    let physical = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
    let adapter = create_schema_evolution_adapter(
        logical,
        physical.clone(),
        StructFieldMatching::FieldId,
        SchemaEvolutionTimezoneMode::Strict,
    )?;
    let batch = RecordBatch::try_new(physical, vec![Arc::new(Int64Array::from(vec![1, 2]))])?;
    let expression = adapter.rewrite(Arc::new(Column::new("values", 0)))?;
    let expression =
        datafusion::physical_expr::simplifier::PhysicalExprSimplifier::new(batch.schema().as_ref())
            .simplify(expression)?;
    let values = expression.evaluate(&batch)?.into_array(2)?;
    assert_eq!(values.data_type(), target.data_type());
    assert_eq!(
        values
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap()
            .value(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .values(),
        &[7, 9]
    );
    Ok(())
}

#[test]
fn virtual_row_numbers_survive_column_mapping() -> Result<()> {
    let row_number =
        Arc::new(Field::new("position", DataType::Int64, false).with_extension_type(RowNumber));
    let logical = Arc::new(Schema::new(vec![Arc::clone(&row_number)]));
    let physical = Arc::new(Schema::new(vec![
        Arc::new(Field::new("data", DataType::Int64, true)),
        row_number,
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&physical),
        vec![
            Arc::new(Int64Array::from(vec![1, 2])),
            Arc::new(Int64Array::from(vec![10, 100])),
        ],
    )?;
    let adapter = create_schema_evolution_adapter(
        Arc::clone(&logical),
        Arc::clone(&physical),
        StructFieldMatching::FieldId,
        SchemaEvolutionTimezoneMode::Strict,
    )?;
    let expr = adapter.rewrite(Arc::new(Column::new("position", 0)))?;
    assert!(
        expr.downcast_ref::<Column>()
            .is_some_and(|column| column.index() == 1)
    );
    assert_eq!(
        expr.evaluate(&batch)?.into_array(2)?.as_ref(),
        batch.column(1).as_ref()
    );
    Ok(())
}

fn variant_field(name: &str) -> Field {
    Field::new(
        name,
        DataType::Struct(
            vec![
                Field::new("metadata", DataType::Binary, false),
                Field::new("value", DataType::Binary, false),
            ]
            .into(),
        ),
        true,
    )
    .with_extension_type(VariantType)
}

fn field_with_id(name: &str, metadata_key: &str, id: i64) -> Arc<Field> {
    Arc::new(
        Field::new(name, DataType::Int64, true)
            .with_metadata(HashMap::from([(metadata_key.to_string(), id.to_string())])),
    )
}

#[test]
fn maps_top_level_columns_by_field_id() -> Result<()> {
    let logical_schema = Arc::new(Schema::new(vec![
        field_with_id("renamed_b", PARQUET_FIELD_ID_META_KEY, 2),
        field_with_id("renamed_a", PARQUET_FIELD_ID_META_KEY, 1),
    ]));
    let physical_schema = Arc::new(Schema::new(vec![
        field_with_id("old_a", PARQUET_FIELD_ID_META_KEY, 1),
        field_with_id("old_b", PARQUET_FIELD_ID_META_KEY, 2),
    ]));
    let adapter = create_schema_evolution_adapter(
        logical_schema,
        Arc::clone(&physical_schema),
        StructFieldMatching::FieldId,
        SchemaEvolutionTimezoneMode::Strict,
    )?;

    let rewritten = adapter.rewrite(Arc::new(Column::new("renamed_b", 0)))?;
    let column = rewritten
        .downcast_ref::<Column>()
        .expect("rewritten column");
    assert_eq!(column.name(), "old_b");
    assert_eq!(column.index(), 1);

    let renamed_in_place = Arc::new(Schema::new(vec![
        field_with_id("renamed_a", PARQUET_FIELD_ID_META_KEY, 1),
        field_with_id("renamed_b", PARQUET_FIELD_ID_META_KEY, 2),
    ]));
    let adapter = create_schema_evolution_adapter(
        renamed_in_place,
        physical_schema,
        StructFieldMatching::FieldId,
        SchemaEvolutionTimezoneMode::Strict,
    )?;
    let rewritten = adapter.rewrite(Arc::new(Column::new("renamed_a", 0)))?;
    let column = rewritten
        .downcast_ref::<Column>()
        .expect("rewritten column");
    assert_eq!(column.name(), "old_a");
    assert_eq!(column.index(), 0);
    Ok(())
}

#[test]
fn narrower_decimals_are_compared_as_stored_and_returned_as_the_table_type() -> Result<()> {
    use datafusion::arrow::array::{AsArray, Decimal64Array};
    use datafusion::arrow::datatypes::Decimal128Type;
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::logical_expr::Operator;
    use datafusion::physical_expr::expressions::BinaryExpr;
    use datafusion::physical_expr::simplifier::PhysicalExprSimplifier;

    let decimal = |name: &str, data_type: DataType| {
        Arc::new(
            Field::new(name, data_type, true).with_metadata(HashMap::from([(
                PARQUET_FIELD_ID_META_KEY.to_string(),
                "1".to_string(),
            )])),
        )
    };
    let logical = Arc::new(Schema::new(vec![decimal(
        "amount",
        DataType::Decimal128(15, 2),
    )]));
    let physical = Arc::new(Schema::new(vec![decimal(
        "amount",
        DataType::Decimal64(15, 2),
    )]));
    let adapter = create_schema_evolution_adapter(
        Arc::clone(&logical),
        Arc::clone(&physical),
        StructFieldMatching::FieldId,
        SchemaEvolutionTimezoneMode::Strict,
    )?;
    let column: Arc<dyn PhysicalExpr> = Arc::new(Column::new("amount", 0));

    let comparison: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
        Arc::clone(&column),
        Operator::Lt,
        Arc::new(Literal::new(ScalarValue::Decimal128(Some(500), 15, 2))),
    ));
    let comparison =
        PhysicalExprSimplifier::new(&physical).simplify(adapter.rewrite(comparison)?)?;
    let comparison = comparison
        .downcast_ref::<BinaryExpr>()
        .expect("a comparison");
    assert!(comparison.left().is::<Column>());
    assert_eq!(
        comparison
            .right()
            .downcast_ref::<Literal>()
            .map(Literal::value),
        Some(&ScalarValue::Decimal64(Some(500), 15, 2))
    );

    let batch = RecordBatch::try_new(
        Arc::clone(&physical),
        vec![Arc::new(
            Decimal64Array::from(vec![Some(-7), None, Some(499)])
                .with_precision_and_scale(15, 2)?,
        )],
    )?;
    let returned = adapter.rewrite(column)?.evaluate(&batch)?.into_array(3)?;
    assert_eq!(returned.data_type(), &DataType::Decimal128(15, 2));
    assert_eq!(
        returned
            .as_primitive::<Decimal128Type>()
            .iter()
            .collect::<Vec<_>>(),
        vec![Some(-7), None, Some(499)]
    );
    Ok(())
}

#[test]
fn decimal_casts_that_change_values_stay_schema_evolution_casts() -> Result<()> {
    assert!(is_decimal_widening(
        &DataType::Decimal128(10, 2),
        &DataType::Decimal128(15, 2)
    ));
    assert!(is_decimal_widening(
        &DataType::Decimal32(7, 2),
        &DataType::Decimal128(7, 2)
    ));
    for (source, target) in [
        (DataType::Decimal64(15, 2), DataType::Decimal128(15, 4)),
        (DataType::Decimal128(15, 2), DataType::Decimal128(10, 2)),
        (DataType::Decimal64(15, 2), DataType::Decimal64(15, 2)),
        (DataType::Int64, DataType::Decimal128(20, 0)),
    ] {
        assert!(
            !is_decimal_widening(&source, &target),
            "{source} to {target}"
        );
    }
    Ok(())
}

#[test]
fn cast_struct_fields_by_column_id() -> Result<()> {
    let source_fields = vec![
        field_with_id("col-a", PARQUET_FIELD_ID_META_KEY, 1),
        field_with_id("col-b", PARQUET_FIELD_ID_META_KEY, 2),
    ];
    let source = Arc::new(StructArray::new(
        source_fields.into(),
        vec![
            Arc::new(Int64Array::from(vec![Some(10)])),
            Arc::new(Int64Array::from(vec![Some(20)])),
        ],
        None,
    )) as ArrayRef;
    let target_fields = vec![
        field_with_id("logical_b", "parquet.field.id", 2),
        field_with_id("logical_a", "parquet.field.id", 1),
    ];
    let target_field = Field::new("root", DataType::Struct(target_fields.clone().into()), true);

    assert!(can_cast_field_with_schema_evolution(
        &Field::new("root", source.data_type().clone(), true),
        &target_field,
        StructFieldMatching::FieldId,
    )?);
    let casted = cast_array_with_schema_evolution(
        &source,
        &target_field,
        &DEFAULT_CAST_OPTIONS,
        StructFieldMatching::FieldId,
    )?;
    let casted = casted
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("struct array");

    assert!(casted.fields().iter().eq(target_fields.iter()));
    assert_eq!(
        casted
            .column_by_name("logical_b")
            .expect("logical_b")
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("int64")
            .value(0),
        20,
    );
    assert_eq!(
        casted
            .column_by_name("logical_a")
            .expect("logical_a")
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("int64")
            .value(0),
        10,
    );
    Ok(())
}

#[test]
fn list_offset_width_cast_preserves_field_ids_and_slices() -> Result<()> {
    let source_fields = vec![
        field_with_id("old_a", PARQUET_FIELD_ID_META_KEY, 1),
        field_with_id("old_b", PARQUET_FIELD_ID_META_KEY, 2),
    ];
    let values: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from(vec![0, 10, 20, 30])),
        Arc::new(Int64Array::from(vec![0, 100, 200, 300])),
    ];
    let source_values = Arc::new(StructArray::new(
        source_fields.clone().into(),
        values.clone(),
        None,
    ));
    let source_element = Arc::new(Field::new(
        "element",
        DataType::Struct(source_fields.into()),
        true,
    ));
    let target_fields = vec![
        field_with_id("renamed_b", PARQUET_FIELD_ID_META_KEY, 2),
        field_with_id("renamed_a", PARQUET_FIELD_ID_META_KEY, 1),
    ];
    let target_values = Arc::new(StructArray::new(
        target_fields.clone().into(),
        vec![values[1].clone(), values[0].clone()],
        None,
    ));
    let target_element = Arc::new(Field::new(
        "element",
        DataType::Struct(target_fields.into()),
        true,
    ));
    let offsets = OffsetBuffer::new(vec![0_i32, 1, 3, 3, 3, 4].into());
    let nulls = Some(NullBuffer::from(vec![true, true, true, false, true]));
    let source: ArrayRef = Arc::new(
        ListArray::new(
            source_element.clone(),
            offsets.clone(),
            source_values,
            nulls.clone(),
        )
        .slice(1, 4),
    );
    let expected: ArrayRef =
        Arc::new(ListArray::new(target_element.clone(), offsets, target_values, nulls).slice(1, 4));

    for target_is_large in [false, true] {
        let (source, expected) = if target_is_large {
            (
                source.clone(),
                cast_with_options(
                    &expected,
                    &DataType::LargeList(target_element.clone()),
                    &DEFAULT_CAST_OPTIONS,
                )?,
            )
        } else {
            (
                cast_with_options(
                    &source,
                    &DataType::LargeList(source_element.clone()),
                    &DEFAULT_CAST_OPTIONS,
                )?,
                expected.clone(),
            )
        };
        let target = Field::new("items", expected.data_type().clone(), true);
        assert!(can_cast_field_with_schema_evolution(
            &Field::new("items", source.data_type().clone(), true),
            &target,
            StructFieldMatching::FieldId,
        )?);
        let actual = cast_array_with_schema_evolution(
            &source,
            &target,
            &DEFAULT_CAST_OPTIONS,
            StructFieldMatching::FieldId,
        )?;
        assert_eq!(actual.to_data(), expected.to_data());
    }
    Ok(())
}

#[test]
fn list_offset_width_cast_checks_element_nullability() -> Result<()> {
    let optional = Arc::new(Field::new("element", DataType::Int64, true));
    let required = Arc::new(Field::new("element", DataType::Int64, false));
    for (source, target) in [
        (
            DataType::List(optional.clone()),
            DataType::LargeList(required.clone()),
        ),
        (DataType::LargeList(optional), DataType::List(required)),
    ] {
        assert!(!can_cast_field_with_schema_evolution(
            &Field::new("items", source, true),
            &Field::new("items", target, true),
            StructFieldMatching::FieldId,
        )?);
    }
    Ok(())
}

#[test]
fn list_offset_width_cast_rejects_overflow() {
    let length = i64::from(i32::MAX) + 1;
    let element = Arc::new(Field::new("element", DataType::Null, true));
    let source: ArrayRef = Arc::new(LargeListArray::new(
        element.clone(),
        OffsetBuffer::new(vec![0, length].into()),
        Arc::new(datafusion::arrow::array::NullArray::new(length as usize)),
        None,
    ));
    let error = cast_array_with_schema_evolution(
        &source,
        &Field::new("items", DataType::List(element), true),
        &DEFAULT_CAST_OPTIONS,
        StructFieldMatching::FieldId,
    )
    .unwrap_err();
    assert!(matches!(
        error,
        DataFusionError::ArrowError(error, _)
            if matches!(*error, datafusion::arrow::error::ArrowError::ComputeError(ref message)
                if message.starts_with("Offset overflow"))
    ));
}

#[test]
fn generic_default_matches_nested_fields_by_name() -> Result<()> {
    let source_by_name = field_with_id("logical", PARQUET_FIELD_ID_META_KEY, 2);
    let source_by_id = field_with_id("old_name", PARQUET_FIELD_ID_META_KEY, 1);
    let source = Arc::new(StructArray::new(
        vec![source_by_name, source_by_id].into(),
        vec![
            Arc::new(Int64Array::from(vec![Some(20)])),
            Arc::new(Int64Array::from(vec![Some(10)])),
        ],
        None,
    )) as ArrayRef;
    let target_child = field_with_id("logical", "parquet.field.id", 1);
    let target_field = Field::new("root", DataType::Struct(vec![target_child].into()), true);

    let casted = cast_array_with_schema_evolution(
        &source,
        &target_field,
        &DEFAULT_CAST_OPTIONS,
        StructFieldMatching::default(),
    )?;
    let casted = casted
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("struct array");
    assert_eq!(
        casted
            .column_by_name("logical")
            .expect("logical")
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("int64")
            .value(0),
        20,
    );
    Ok(())
}

#[test]
fn generic_name_mode_rejects_structs_without_field_overlap() {
    let source = Arc::new(StructArray::new(
        vec![Arc::new(Field::new("old", DataType::Int64, true))].into(),
        vec![Arc::new(Int64Array::from(vec![Some(10)]))],
        None,
    )) as ArrayRef;
    let target_field = Field::new(
        "root",
        DataType::Struct(vec![Arc::new(Field::new("new", DataType::Int64, true))].into()),
        true,
    );

    let error = cast_array_with_schema_evolution(
        &source,
        &target_field,
        &DEFAULT_CAST_OPTIONS,
        StructFieldMatching::Name,
    )
    .expect_err("zero-overlap name-based structs must fail");

    assert!(error.to_string().contains("no field name overlap"));
}

#[test]
fn relaxed_timezone_cast_scales_without_shifting_values() -> Result<()> {
    let source = Arc::new(TimestampMillisecondArray::from(vec![Some(1_000)])) as ArrayRef;
    let target = Field::new(
        "ts",
        DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("Europe/Amsterdam"))),
        true,
    );

    let casted = cast_array_with_schema_evolution_relaxed_tz(
        &source,
        &target,
        &DEFAULT_CAST_OPTIONS,
        StructFieldMatching::Name,
    )?;
    let timestamp = casted
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .expect("timestamp");

    assert_eq!(timestamp.value(0), 1_000_000);
    assert_eq!(timestamp.data_type(), target.data_type());
    Ok(())
}

#[test]
fn identical_schema_evolution_reuses_array() -> Result<()> {
    let source = Arc::new(Int64Array::from(vec![Some(10), None])) as ArrayRef;
    let target = Field::new("value", DataType::Int64, true);

    let casted = cast_array_with_schema_evolution_relaxed_tz(
        &source,
        &target,
        &DEFAULT_CAST_OPTIONS,
        StructFieldMatching::Name,
    )?;

    assert!(Arc::ptr_eq(&source, &casted));
    Ok(())
}

#[test]
fn relaxed_timezone_cast_recurses_into_structs() -> Result<()> {
    let source_child = Arc::new(Field::new(
        "ts",
        DataType::Timestamp(TimeUnit::Millisecond, Some(Arc::from("UTC"))),
        true,
    ));
    let source = Arc::new(StructArray::new(
        vec![Arc::clone(&source_child)].into(),
        vec![Arc::new(
            TimestampMillisecondArray::from(vec![Some(1_000)]).with_timezone("UTC"),
        )],
        None,
    )) as ArrayRef;
    let target_child = Arc::new(Field::new(
        "ts",
        DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("Europe/Amsterdam"))),
        true,
    ));
    let target = Field::new(
        "root",
        DataType::Struct(vec![Arc::clone(&target_child)].into()),
        true,
    );

    let casted = cast_array_with_schema_evolution_relaxed_tz(
        &source,
        &target,
        &DEFAULT_CAST_OPTIONS,
        StructFieldMatching::Name,
    )?;
    let casted = casted
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("struct");
    let timestamp = casted
        .column(0)
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .expect("timestamp");

    assert_eq!(timestamp.value(0), 1_000_000);
    assert_eq!(timestamp.data_type(), target_child.data_type());
    Ok(())
}

#[test]
fn missing_non_nullable_mapped_field_is_rejected() {
    let source = Arc::new(StructArray::new(
        vec![Arc::new(Field::new("other", DataType::Int64, true))].into(),
        vec![Arc::new(Int64Array::from(vec![Some(10)]))],
        None,
    )) as ArrayRef;
    let target_child = Arc::new(Field::new("required", DataType::Int64, false));
    let target_field = Field::new("root", DataType::Struct(vec![target_child].into()), true);

    let error = cast_array_with_schema_evolution(
        &source,
        &target_field,
        &DEFAULT_CAST_OPTIONS,
        StructFieldMatching::FieldId,
    )
    .expect_err("missing non-nullable field must fail");

    assert!(
        error
            .to_string()
            .contains("target field 'required' is non-nullable")
    );
}

#[test]
fn cast_array_unshreds_variant_without_value_field() -> Result<()> {
    let metadata = BinaryViewArray::from_iter_values(vec![&[0x01, 0x00, 0x00][..]]);
    let typed_value = Int64Array::from(vec![Some(42)]);
    let source = Arc::new(StructArray::new(
        vec![
            Arc::new(Field::new("metadata", DataType::BinaryView, false)),
            Arc::new(Field::new("typed_value", DataType::Int64, true)),
        ]
        .into(),
        vec![Arc::new(metadata), Arc::new(typed_value)],
        None,
    )) as ArrayRef;
    let source_field = Field::new("payload", source.data_type().clone(), true);
    let target_field = variant_field("payload");

    assert!(can_cast_field_with_schema_evolution(
        &source_field,
        &target_field,
        StructFieldMatching::Name,
    )?);
    let casted = cast_array_with_schema_evolution(
        &source,
        &target_field,
        &DEFAULT_CAST_OPTIONS,
        StructFieldMatching::Name,
    )?;

    assert_eq!(casted.data_type(), target_field.data_type());
    let json = variant_to_json(&casted)?;
    assert_eq!(json.value(0), "42");
    Ok(())
}

#[test]
fn cast_array_unshreds_nested_variant() -> Result<()> {
    let json = Arc::new(StringArray::from(vec![Some(r#"{"id":1,"name":"alice"}"#)])) as ArrayRef;
    let variant = json_to_variant(&json)?;
    let shredding_type = DataType::Struct(
        vec![
            Field::new("id", DataType::Int64, true),
            Field::new("name", DataType::Utf8, true),
        ]
        .into(),
    );
    let shredded = shred_variant(&variant, &shredding_type)?;
    let source_payload = Arc::new(shredded.into_inner()) as ArrayRef;
    let source = Arc::new(StructArray::new(
        vec![Arc::new(Field::new(
            "payload",
            source_payload.data_type().clone(),
            true,
        ))]
        .into(),
        vec![source_payload],
        None,
    )) as ArrayRef;
    let target_payload = Arc::new(variant_field("payload"));
    let target_field = Field::new("root", DataType::Struct(vec![target_payload].into()), true);

    let casted = cast_array_with_schema_evolution(
        &source,
        &target_field,
        &DEFAULT_CAST_OPTIONS,
        StructFieldMatching::Name,
    )?;
    let casted_struct = casted
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("struct array");
    let payload = casted_struct
        .column_by_name("payload")
        .expect("payload column");
    let json = variant_to_json(payload)?;
    let value: serde_json::Value = serde_json::from_str(json.value(0)).unwrap();

    assert_eq!(value, serde_json::json!({"id": 1, "name": "alice"}));
    Ok(())
}

#[test]
fn cast_array_unshreds_list_element_variant() -> Result<()> {
    let json = Arc::new(StringArray::from(vec![Some("42")])) as ArrayRef;
    let variant = json_to_variant(&json)?;
    let shredded = shred_variant(&variant, &DataType::Int64)?;
    let source_values = Arc::new(shredded.into_inner()) as ArrayRef;
    let source = Arc::new(ListArray::new(
        Arc::new(Field::new(
            "element",
            source_values.data_type().clone(),
            true,
        )),
        OffsetBuffer::new(vec![0_i32, 1].into()),
        source_values,
        None,
    )) as ArrayRef;
    let target_field = Field::new(
        "items",
        DataType::List(Arc::new(variant_field("element"))),
        true,
    );

    let casted = cast_array_with_schema_evolution(
        &source,
        &target_field,
        &DEFAULT_CAST_OPTIONS,
        StructFieldMatching::Name,
    )?;
    let casted_list = casted
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("list array");
    let json = variant_to_json(casted_list.values())?;

    assert_eq!(json.value(0), "42");
    Ok(())
}

#[test]
fn widenings_that_keep_values_and_order() {
    use DataType::*;
    for (source, target) in [
        (Int32, Int32),
        (Utf8, Utf8View),
        (LargeBinary, Binary),
        (Int32, Int64),
        (UInt16, UInt64),
        (Float32, Float64),
        (Decimal128(8, 0), Decimal128(38, 0)),
        (Decimal64(12, 2), Decimal128(20, 2)),
        (Date32, Timestamp(TimeUnit::Microsecond, None)),
        (
            Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
            Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
        ),
    ] {
        assert!(widens_exactly(&source, &target), "{source} -> {target}");
    }
    for (source, target) in [
        (Int64, Int32),
        (Int32, UInt64),
        (Int64, Float64),
        (Float64, Float32),
        (Decimal128(38, 0), Decimal128(8, 0)),
        (Decimal128(8, 0), Decimal128(38, 2)),
        (Int64, Utf8),
        (Utf8, Int64),
        (Date32, Timestamp(TimeUnit::Microsecond, Some("UTC".into()))),
        (
            Timestamp(TimeUnit::Microsecond, None),
            Timestamp(TimeUnit::Millisecond, None),
        ),
        (
            Timestamp(TimeUnit::Microsecond, None),
            Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
        ),
    ] {
        assert!(!widens_exactly(&source, &target), "{source} -> {target}");
    }
}

#[test]
fn a_table_field_is_found_in_a_file_as_the_reader_finds_it() {
    let file = vec![
        field_with_id("COMMENT", PARQUET_FIELD_ID_META_KEY, 9),
        field_with_id("KEY", PARQUET_FIELD_ID_META_KEY, 1),
    ];
    // By field ID, wherever the file puts it and whatever it calls it.
    let found = file_field_of(&file, &field_with_id("key", PARQUET_FIELD_ID_META_KEY, 1));
    assert_eq!(found.map(|(index, _)| index), Some(1));
    assert!(file_field_of(&file, &field_with_id("KEY", PARQUET_FIELD_ID_META_KEY, 2)).is_none());
    // A file without IDs: by a name-mapping alias, or by name for a table field without an ID.
    let unnumbered = vec![
        Arc::new(Field::new("k", DataType::Int64, true)),
        Arc::new(Field::new("key", DataType::Int64, true)),
    ];
    let aliased = Field::new("key", DataType::Int64, true).with_metadata(HashMap::from([
        (PARQUET_FIELD_ID_META_KEY.to_string(), "1".to_string()),
        (
            FIELD_ALIASES_METADATA_KEY.to_string(),
            r#"["k"]"#.to_string(),
        ),
    ]));
    assert_eq!(
        file_field_of(&unnumbered, &aliased).map(|(index, _)| index),
        Some(0)
    );
    let unaliased = Field::new("key", DataType::Int64, true).with_metadata(HashMap::from([(
        PARQUET_FIELD_ID_META_KEY.to_string(),
        "1".to_string(),
    )]));
    assert!(file_field_of(&unnumbered, &unaliased).is_none());
    let named = Field::new("key", DataType::Int64, true);
    assert_eq!(
        file_field_of(&unnumbered, &named).map(|(index, _)| index),
        Some(1)
    );
}
