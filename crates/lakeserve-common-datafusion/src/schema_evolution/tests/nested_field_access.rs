use datafusion::arrow::array::{Array, Int32Array};
use datafusion::config::ConfigOptions;
use datafusion::logical_expr::ScalarUDF;

use super::*;

fn struct_field(name: &str, children: Vec<Field>) -> Field {
    Field::new(name, DataType::Struct(children.into()), true)
}

fn get_field(
    source: Arc<dyn PhysicalExpr>,
    name: &str,
    schema: &Schema,
) -> Result<Arc<dyn PhysicalExpr>> {
    Ok(Arc::new(ScalarFunctionExpr::try_new(
        Arc::new(ScalarUDF::from(GetFieldFunc::new())),
        vec![
            source,
            Arc::new(Literal::new(ScalarValue::Utf8(Some(name.to_string())))),
        ],
        schema,
        Arc::new(ConfigOptions::default()),
    )?))
}

fn adapter(logical: &Schema, physical: &Schema) -> Result<Arc<dyn PhysicalExprAdapter>> {
    create_schema_evolution_adapter(
        Arc::new(logical.clone()),
        Arc::new(physical.clone()),
        StructFieldMatching::Name,
        SchemaEvolutionTimezoneMode::Strict,
    )
}

/// The source of the outermost field access of a rewritten expression.
fn access_source(expr: &Arc<dyn PhysicalExpr>) -> Arc<dyn PhysicalExpr> {
    Arc::clone(expr.children().first().expect("a field access source"))
}

fn s_logical() -> Schema {
    Schema::new(vec![struct_field(
        "s",
        vec![
            Field::new("a", DataType::Int64, true),
            Field::new("b", DataType::Utf8, true),
        ],
    )])
}

fn only_b() -> Schema {
    Schema::new(vec![struct_field(
        "s",
        vec![Field::new("b", DataType::Utf8, true)],
    )])
}

#[test]
fn a_missing_leaf_is_a_typed_null_instead_of_a_cast_of_the_struct() -> Result<()> {
    let logical = s_logical();
    let access = get_field(Arc::new(Column::new("s", 0)), "a", &logical)?;
    let rewritten = adapter(&logical, &only_b())?.rewrite(access)?;
    let literal = rewritten.downcast_ref::<Literal>().expect("a literal");
    assert_eq!(literal.value(), &ScalarValue::Int64(None));
    Ok(())
}

#[test]
fn a_missing_intermediate_struct_makes_the_whole_path_null() -> Result<()> {
    let logical = Schema::new(vec![struct_field(
        "s",
        vec![
            struct_field("t", vec![Field::new("a", DataType::Int64, true)]),
            Field::new("b", DataType::Utf8, true),
        ],
    )]);
    let inner = get_field(Arc::new(Column::new("s", 0)), "t", &logical)?;
    let access = get_field(inner, "a", &logical)?;
    let rewritten = adapter(&logical, &only_b())?.rewrite(access)?;
    let literal = rewritten.downcast_ref::<Literal>().expect("a literal");
    assert_eq!(literal.value(), &ScalarValue::Int64(None));
    Ok(())
}

#[test]
fn a_present_leaf_reads_the_physical_column_without_a_cast() -> Result<()> {
    let logical = Schema::new(vec![struct_field(
        "s",
        vec![
            Field::new("a", DataType::Int64, true),
            Field::new("b", DataType::Utf8, true),
            Field::new("c", DataType::Int32, true),
        ],
    )]);
    let physical_children = vec![
        Arc::new(Field::new("b", DataType::Utf8, true)),
        Arc::new(Field::new("a", DataType::Int64, true)),
    ];
    let physical = Schema::new(vec![
        Field::new("x", DataType::Int32, true),
        Field::new(
            "s",
            DataType::Struct(physical_children.clone().into()),
            true,
        ),
    ]);
    let access = get_field(Arc::new(Column::new("s", 0)), "a", &logical)?;
    let rewritten = adapter(&logical, &physical)?.rewrite(access)?;
    let source = access_source(&rewritten);
    let column = source.downcast_ref::<Column>().expect("a bare column");
    assert_eq!(column.index(), 1);

    let batch = RecordBatch::try_new(
        Arc::new(physical),
        vec![
            Arc::new(Int32Array::from(vec![1, 2])),
            Arc::new(StructArray::new(
                physical_children.into(),
                vec![
                    Arc::new(StringArray::from(vec!["p", "q"])),
                    Arc::new(Int64Array::from(vec![Some(5), None])),
                ],
                None,
            )),
        ],
    )?;
    let values = rewritten.evaluate(&batch)?.into_array(2)?;
    assert_eq!(values.null_count(), 1);
    let values = values
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("integers");
    assert_eq!(values.value(0), 5);
    Ok(())
}

#[test]
fn a_sibling_conversion_keeps_the_cast_of_the_struct() -> Result<()> {
    let logical = s_logical();
    let physical = Schema::new(vec![struct_field(
        "s",
        vec![
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Utf8, true),
        ],
    )]);
    // `a` is converted from a narrower type, so the whole struct stays behind its cast.
    let access = get_field(Arc::new(Column::new("s", 0)), "b", &logical)?;
    let rewritten = adapter(&logical, &physical)?.rewrite(access)?;
    assert!(
        access_source(&rewritten)
            .downcast_ref::<SchemaEvolutionCastColumnExpr>()
            .is_some()
    );
    Ok(())
}

#[test]
fn a_missing_leaf_with_a_default_keeps_the_cast_of_the_struct() -> Result<()> {
    let default = encode_field_default(&ScalarValue::Int64(Some(7)))?;
    let logical = Schema::new(vec![struct_field(
        "s",
        vec![
            Field::new("a", DataType::Int64, true).with_metadata(HashMap::from([(
                FIELD_DEFAULT_METADATA_KEY.to_string(),
                default,
            )])),
            Field::new("b", DataType::Utf8, true),
        ],
    )]);
    let access = get_field(Arc::new(Column::new("s", 0)), "a", &logical)?;
    let rewritten = adapter(&logical, &only_b())?.rewrite(access)?;
    assert!(
        access_source(&rewritten)
            .downcast_ref::<SchemaEvolutionCastColumnExpr>()
            .is_some()
    );
    Ok(())
}

#[test]
fn a_missing_required_field_is_still_rejected() -> Result<()> {
    let logical = Schema::new(vec![struct_field(
        "s",
        vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Utf8, true),
        ],
    )]);
    let access = get_field(Arc::new(Column::new("s", 0)), "b", &logical)?;
    assert!(adapter(&logical, &only_b())?.rewrite(access).is_err());
    Ok(())
}

#[test]
fn a_struct_without_name_overlap_is_still_rejected() -> Result<()> {
    let logical = s_logical();
    let physical = Schema::new(vec![struct_field(
        "s",
        vec![Field::new("other", DataType::Utf8, true)],
    )]);
    let access = get_field(Arc::new(Column::new("s", 0)), "a", &logical)?;
    assert!(adapter(&logical, &physical)?.rewrite(access).is_err());
    Ok(())
}

#[test]
fn an_explicit_cast_of_the_struct_is_not_narrowed() -> Result<()> {
    let logical = s_logical();
    let cast: Arc<dyn PhysicalExpr> = Arc::new(CastExpr::new_with_target_field(
        Arc::new(Column::new("s", 0)),
        Arc::new(logical.field(0).clone()),
        None,
    ));
    let access = get_field(cast, "a", &logical)?;
    let rewritten = adapter(&logical, &only_b())?.rewrite(access)?;
    let source = access_source(&rewritten);
    let cast = source.downcast_ref::<CastExpr>().expect("the user's cast");
    assert!(
        cast.expr()
            .downcast_ref::<SchemaEvolutionCastColumnExpr>()
            .is_some()
    );
    Ok(())
}
