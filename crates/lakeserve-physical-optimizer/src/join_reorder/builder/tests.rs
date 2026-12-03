use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::common::ScalarValue;
use datafusion::physical_expr::expressions::{Column, Literal};
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::HashJoinExec;
use datafusion::physical_plan::placeholder_row::PlaceholderRowExec;
use datafusion::physical_plan::projection::ProjectionExpr;

use super::*;

#[test]
fn test_graph_builder_creation() {
    let builder = GraphBuilder::default();
    assert_eq!(builder.relation_counter, 0);
    assert!(builder.graph.relations.is_empty() && builder.graph.edges.is_empty());
}

#[test]
fn test_build_with_simple_plan() -> Result<()> {
    let mut builder = GraphBuilder::default();
    let schema = Arc::new(Schema::new(vec![Field::new(
        "col1",
        DataType::Int32,
        false,
    )]));
    let plan = Arc::new(EmptyExec::new(schema));

    let result = builder.build(plan)?;
    // A plan without joins builds a single relation, which is not reorderable.
    assert!(result.is_none());

    Ok(())
}

#[test]
fn test_build_with_single_relation() -> Result<()> {
    let mut builder = GraphBuilder::default();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("name", DataType::Utf8, false),
    ]));
    let plan = Arc::new(EmptyExec::new(schema));

    let result = builder.build(plan)?;
    // Single relation returns None (no joins to reorder)
    assert!(result.is_none());

    Ok(())
}

#[test]
fn test_visit_plan_identifies_base_relations() {
    let mut builder = GraphBuilder::default();
    let schema = Arc::new(Schema::new(vec![Field::new(
        "col1",
        DataType::Int32,
        false,
    )]));
    let plan = Arc::new(EmptyExec::new(schema));

    // EmptyExec is handled as a base relation in visit_plan

    // Test the visit_plan method creates a relation node
    let column_map = match builder.visit_plan(plan) {
        Ok(map) => map,
        Err(_) => unreachable!("visit_plan should succeed in test"),
    };
    assert_eq!(column_map.len(), 1);
    assert_eq!(builder.graph.relation_count(), 1);

    // Verify the column map entry
    match &column_map[0] {
        ColumnMapEntry::Stable {
            relation_id,
            column_index,
        } => {
            assert_eq!(*relation_id, 0);
            assert_eq!(*column_index, 0);
        }
        _ => unreachable!("Expected Stable column map entry"),
    }
}

#[test]
fn test_visit_inner_join_simple() -> Result<()> {
    use datafusion::common::NullEquality;
    use datafusion::physical_plan::joins::PartitionMode;

    let mut builder = GraphBuilder::default();

    let schema1 = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("name", DataType::Utf8, false),
    ]));
    let schema2 = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("value", DataType::Int32, false),
    ]));

    let left_plan = Arc::new(EmptyExec::new(schema1.clone()));
    let right_plan = Arc::new(EmptyExec::new(schema2.clone()));

    // Create join conditions (id = id)
    let left_col = Arc::new(Column::new("id", 0)) as Arc<dyn PhysicalExpr>;
    let right_col = Arc::new(Column::new("id", 0)) as Arc<dyn PhysicalExpr>;
    let on_conditions = vec![(left_col.clone(), right_col.clone())];

    let join_plan = Arc::new(HashJoinExec::try_new(
        left_plan,
        right_plan,
        on_conditions,
        None, // No filter initially
        &JoinType::Inner,
        None, // projection
        PartitionMode::Auto,
        NullEquality::NullEqualsNothing,
        false, // null_aware
    )?);

    let result = builder.visit_hash_join(&join_plan);
    assert!(result.is_ok());

    // Check that an edge was created
    assert_eq!(builder.graph.edges.len(), 1);
    // Check that two relations were created (left and right)
    assert_eq!(builder.graph.relation_count(), 2);

    Ok(())
}

/// `(a JOIN b ON a.k = b.k) JOIN c ON b.k = c.k AND b.v = c.v` over relations of columns
/// (k, v).
fn chained_joins() -> Result<Arc<dyn ExecutionPlan>> {
    use datafusion::physical_plan::joins::PartitionMode;

    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int32, false),
        Field::new("v", DataType::Int32, false),
    ]));
    let relation = || Arc::new(EmptyExec::new(Arc::clone(&schema))) as Arc<dyn ExecutionPlan>;
    let column = |name: &str, index: usize| Arc::new(Column::new(name, index)) as PhysicalExprRef;
    let ab = Arc::new(HashJoinExec::try_new(
        relation(),
        relation(),
        vec![(column("k", 0), column("k", 0))],
        None,
        &JoinType::Inner,
        None,
        PartitionMode::Auto,
        NullEquality::NullEqualsNothing,
        false,
    )?);
    // The join's output columns: a.k, a.v, b.k, b.v.
    Ok(Arc::new(HashJoinExec::try_new(
        ab,
        relation(),
        vec![
            (column("k", 2), column("k", 0)),
            (column("v", 3), column("v", 1)),
        ],
        None,
        &JoinType::Inner,
        None,
        PartitionMode::Auto,
        NullEquality::NullEqualsNothing,
        false,
    )?))
}

#[test]
fn test_implied_edges_join_relations_equal_through_another() -> Result<()> {
    let mut builder = GraphBuilder::default();
    let Some((graph, _)) = builder.build(chained_joins()?)? else {
        unreachable!("three joined relations are reorderable");
    };
    let pairs = graph
        .edges
        .iter()
        .flat_map(|edge| edge.equi_pairs.iter())
        .map(|(l, r)| {
            let mut pair = [
                (l.relation_id, l.column_index),
                (r.relation_id, r.column_index),
            ];
            pair.sort();
            pair
        })
        .collect::<Vec<_>>();
    // a.k = c.k follows from a.k = b.k and b.k = c.k; nothing relates a.v to c.v.
    assert!(pairs.contains(&[(0, 0), (2, 0)]), "{pairs:?}");
    assert!(!pairs.contains(&[(0, 1), (2, 1)]), "{pairs:?}");
    assert_eq!(pairs.len(), 4, "{pairs:?}");
    Ok(())
}

#[test]
fn test_non_inner_join_is_region_boundary() -> Result<()> {
    use datafusion::common::NullEquality;
    use datafusion::physical_plan::joins::PartitionMode;

    let schema_left = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
    let schema_right = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
    let left_plan = Arc::new(EmptyExec::new(schema_left));
    let right_plan = Arc::new(EmptyExec::new(schema_right));
    let join_plan = Arc::new(HashJoinExec::try_new(
        left_plan,
        right_plan,
        vec![(
            Arc::new(Column::new("id", 0)) as Arc<dyn PhysicalExpr>,
            Arc::new(Column::new("id", 0)) as Arc<dyn PhysicalExpr>,
        )],
        None,
        &JoinType::Left,
        None,
        PartitionMode::Auto,
        NullEquality::NullEqualsNothing,
        false,
    )?) as Arc<dyn ExecutionPlan>;

    let mut disabled = GraphBuilder::default();
    assert!(
        disabled.build(join_plan.clone())?.is_none(),
        "non-inner joins remain reorder boundaries"
    );
    Ok(())
}

#[test]
fn test_trivial_projection_is_seen_through_for_region_building() -> Result<()> {
    use datafusion::common::NullEquality;
    use datafusion::physical_plan::joins::PartitionMode;

    let mut builder = GraphBuilder::default();

    // A(a_id) JOIN B(b_id) -> (a_id, b_id)
    let schema_a = Arc::new(Schema::new(vec![Field::new(
        "a_id",
        DataType::Int32,
        false,
    )]));
    let schema_b = Arc::new(Schema::new(vec![Field::new(
        "b_id",
        DataType::Int32,
        false,
    )]));
    let schema_c = Arc::new(Schema::new(vec![Field::new(
        "c_id",
        DataType::Int32,
        false,
    )]));

    let a = Arc::new(EmptyExec::new(schema_a)) as Arc<dyn ExecutionPlan>;
    let b = Arc::new(EmptyExec::new(schema_b)) as Arc<dyn ExecutionPlan>;
    let c = Arc::new(EmptyExec::new(schema_c)) as Arc<dyn ExecutionPlan>;

    let ab = Arc::new(HashJoinExec::try_new(
        a,
        b,
        vec![(
            Arc::new(Column::new("a_id", 0)) as Arc<dyn PhysicalExpr>,
            Arc::new(Column::new("b_id", 0)) as Arc<dyn PhysicalExpr>,
        )],
        None,
        &JoinType::Inner,
        None,
        PartitionMode::Partitioned,
        NullEquality::NullEqualsNothing,
        false, // null_aware
    )?);

    // Trivial projection over AB: identity (same indices) but with renamed aliases.
    let ab_proj = Arc::new(ProjectionExec::try_new(
        [
            ProjectionExpr {
                expr: Arc::new(Column::new("a_id", 0)),
                alias: "a_id_renamed".to_string(),
            },
            ProjectionExpr {
                expr: Arc::new(Column::new("b_id", 1)),
                alias: "b_id_renamed".to_string(),
            },
        ],
        ab,
    )?);

    // (AB_proj) JOIN C on a_id_renamed = c_id
    let top = Arc::new(HashJoinExec::try_new(
        ab_proj,
        c,
        vec![(
            Arc::new(Column::new("a_id_renamed", 0)) as Arc<dyn PhysicalExpr>,
            Arc::new(Column::new("c_id", 0)) as Arc<dyn PhysicalExpr>,
        )],
        None,
        &JoinType::Inner,
        None,
        PartitionMode::Partitioned,
        NullEquality::NullEqualsNothing,
        false, // null_aware
    )?) as Arc<dyn ExecutionPlan>;

    let Some((graph, _col_map)) = builder.build(top)? else {
        return Err(DataFusionError::Internal("expected a graph".to_string()));
    };
    assert_eq!(
        graph.relation_count(),
        3,
        "trivial projection should be seen through so the region includes A, B, and C"
    );
    Ok(())
}

#[test]
fn test_trivial_projection_permutation_is_seen_through_for_region_building() -> Result<()> {
    use datafusion::common::NullEquality;
    use datafusion::physical_plan::joins::PartitionMode;

    let mut builder = GraphBuilder::default();

    // A(a_id) JOIN B(b_id) -> (a_id, b_id)
    let schema_a = Arc::new(Schema::new(vec![Field::new(
        "a_id",
        DataType::Int32,
        false,
    )]));
    let schema_b = Arc::new(Schema::new(vec![Field::new(
        "b_id",
        DataType::Int32,
        false,
    )]));
    let schema_c = Arc::new(Schema::new(vec![Field::new(
        "c_id",
        DataType::Int32,
        false,
    )]));

    let a = Arc::new(EmptyExec::new(schema_a)) as Arc<dyn ExecutionPlan>;
    let b = Arc::new(EmptyExec::new(schema_b)) as Arc<dyn ExecutionPlan>;
    let c = Arc::new(EmptyExec::new(schema_c)) as Arc<dyn ExecutionPlan>;

    let ab = Arc::new(HashJoinExec::try_new(
        a,
        b,
        vec![(
            Arc::new(Column::new("a_id", 0)) as Arc<dyn PhysicalExpr>,
            Arc::new(Column::new("b_id", 0)) as Arc<dyn PhysicalExpr>,
        )],
        None,
        &JoinType::Inner,
        None,
        PartitionMode::Partitioned,
        NullEquality::NullEqualsNothing,
        false, // null_aware
    )?);

    // Trivial projection over AB: pure permutation of columns (no prune/dup/exprs).
    let ab_proj = Arc::new(ProjectionExec::try_new(
        [
            ProjectionExpr {
                expr: Arc::new(Column::new("b_id", 1)),
                alias: "b_first".to_string(),
            },
            ProjectionExpr {
                expr: Arc::new(Column::new("a_id", 0)),
                alias: "a_second".to_string(),
            },
        ],
        ab,
    )?);

    // (AB_proj) JOIN C on a_second (idx=1) = c_id
    let top = Arc::new(HashJoinExec::try_new(
        ab_proj,
        c,
        vec![(
            Arc::new(Column::new("a_second", 1)) as Arc<dyn PhysicalExpr>,
            Arc::new(Column::new("c_id", 0)) as Arc<dyn PhysicalExpr>,
        )],
        None,
        &JoinType::Inner,
        None,
        PartitionMode::Partitioned,
        NullEquality::NullEqualsNothing,
        false, // null_aware
    )?) as Arc<dyn ExecutionPlan>;

    let Some((graph, _col_map)) = builder.build(top)? else {
        return Err(DataFusionError::Internal("expected a graph".to_string()));
    };
    assert_eq!(
        graph.relation_count(),
        3,
        "permutation-only projection should be seen through so the region includes A, B, and C"
    );
    Ok(())
}

#[test]
fn test_projection_with_expression_is_boundary_leaf() -> Result<()> {
    use datafusion::common::NullEquality;
    use datafusion::physical_plan::joins::PartitionMode;

    let mut builder = GraphBuilder::default();

    // A(a_id) JOIN B(b_id) -> (a_id, b_id)
    let schema_a = Arc::new(Schema::new(vec![Field::new(
        "a_id",
        DataType::Int32,
        false,
    )]));
    let schema_b = Arc::new(Schema::new(vec![Field::new(
        "b_id",
        DataType::Int32,
        false,
    )]));
    let schema_c = Arc::new(Schema::new(vec![Field::new(
        "c_id",
        DataType::Int32,
        false,
    )]));

    let a = Arc::new(EmptyExec::new(schema_a)) as Arc<dyn ExecutionPlan>;
    let b = Arc::new(EmptyExec::new(schema_b)) as Arc<dyn ExecutionPlan>;
    let c = Arc::new(EmptyExec::new(schema_c)) as Arc<dyn ExecutionPlan>;

    let ab = Arc::new(HashJoinExec::try_new(
        a,
        b,
        vec![(
            Arc::new(Column::new("a_id", 0)) as Arc<dyn PhysicalExpr>,
            Arc::new(Column::new("b_id", 0)) as Arc<dyn PhysicalExpr>,
        )],
        None,
        &JoinType::Inner,
        None,
        PartitionMode::Partitioned,
        NullEquality::NullEqualsNothing,
        false, // null_aware
    )?);

    // Non-trivial projection: contains a computed expression.
    let ab_proj = Arc::new(ProjectionExec::try_new(
        [
            ProjectionExpr {
                expr: Arc::new(Column::new("a_id", 0)),
                alias: "a_id_only".to_string(),
            },
            ProjectionExpr {
                expr: Arc::new(Literal::new(ScalarValue::Int32(Some(1)))),
                alias: "one".to_string(),
            },
        ],
        ab,
    )?);

    // (AB_proj) JOIN C on a_id_only = c_id
    let top = Arc::new(HashJoinExec::try_new(
        ab_proj,
        c,
        vec![(
            Arc::new(Column::new("a_id_only", 0)) as Arc<dyn PhysicalExpr>,
            Arc::new(Column::new("c_id", 0)) as Arc<dyn PhysicalExpr>,
        )],
        None,
        &JoinType::Inner,
        None,
        PartitionMode::Partitioned,
        NullEquality::NullEqualsNothing,
        false, // null_aware
    )?) as Arc<dyn ExecutionPlan>;

    let Some((graph, _col_map)) = builder.build(top)? else {
        return Err(DataFusionError::Internal("expected a graph".to_string()));
    };
    assert_eq!(
        graph.relation_count(),
        2,
        "projection with expressions should be a boundary leaf so AB is treated as one relation"
    );
    Ok(())
}

#[test]
fn test_column_only_projection_pruning_is_seen_through_for_region_building() -> Result<()> {
    use datafusion::common::NullEquality;
    use datafusion::physical_plan::joins::PartitionMode;

    let mut builder = GraphBuilder::default();

    // A(a_id) JOIN B(b_id) -> (a_id, b_id)
    let schema_a = Arc::new(Schema::new(vec![Field::new(
        "a_id",
        DataType::Int32,
        false,
    )]));
    let schema_b = Arc::new(Schema::new(vec![Field::new(
        "b_id",
        DataType::Int32,
        false,
    )]));
    let schema_c = Arc::new(Schema::new(vec![Field::new(
        "c_id",
        DataType::Int32,
        false,
    )]));

    let a = Arc::new(EmptyExec::new(schema_a)) as Arc<dyn ExecutionPlan>;
    let b = Arc::new(EmptyExec::new(schema_b)) as Arc<dyn ExecutionPlan>;
    let c = Arc::new(EmptyExec::new(schema_c)) as Arc<dyn ExecutionPlan>;

    let ab = Arc::new(HashJoinExec::try_new(
        a,
        b,
        vec![(
            Arc::new(Column::new("a_id", 0)) as Arc<dyn PhysicalExpr>,
            Arc::new(Column::new("b_id", 0)) as Arc<dyn PhysicalExpr>,
        )],
        None,
        &JoinType::Inner,
        None,
        PartitionMode::Partitioned,
        NullEquality::NullEqualsNothing,
        false, // null_aware
    )?);

    // Column-only projection with pruning (drops b_id).
    let ab_proj = Arc::new(ProjectionExec::try_new(
        [ProjectionExpr {
            expr: Arc::new(Column::new("a_id", 0)),
            alias: "a_id_only".to_string(),
        }],
        ab,
    )?);

    // (AB_proj) JOIN C on a_id_only = c_id
    let top = Arc::new(HashJoinExec::try_new(
        ab_proj,
        c,
        vec![(
            Arc::new(Column::new("a_id_only", 0)) as Arc<dyn PhysicalExpr>,
            Arc::new(Column::new("c_id", 0)) as Arc<dyn PhysicalExpr>,
        )],
        None,
        &JoinType::Inner,
        None,
        PartitionMode::Partitioned,
        NullEquality::NullEqualsNothing,
        false, // null_aware
    )?) as Arc<dyn ExecutionPlan>;

    let Some((graph, _col_map)) = builder.build(top)? else {
        return Err(DataFusionError::Internal("expected a graph".to_string()));
    };
    assert_eq!(
        graph.relation_count(),
        3,
        "column-only projection with pruning should be seen through so the region includes A, B, and C"
    );
    Ok(())
}

#[test]
fn test_filter_leaf_adjusts_statistics_and_penalizes_cardinality() -> Result<()> {
    // Build an input plan with exact row count statistics.
    let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, true)]));
    let input = Arc::new(PlaceholderRowExec::new(schema));

    // Use a predicate shape that the interval analysis doesn't support so we deterministically
    // fall back to `default_selectivity`:
    //
    // (a > 0) OR (a < 0)
    let a = Arc::new(Column::new("a", 0)) as Arc<dyn PhysicalExpr>;
    let gt0 = Arc::new(BinaryExpr::new(
        a.clone(),
        Operator::Gt,
        Arc::new(Literal::new(ScalarValue::Int32(Some(0)))),
    )) as Arc<dyn PhysicalExpr>;
    let lt0 = Arc::new(BinaryExpr::new(
        a,
        Operator::Lt,
        Arc::new(Literal::new(ScalarValue::Int32(Some(0)))),
    )) as Arc<dyn PhysicalExpr>;
    let pred: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(gt0, Operator::Or, lt0));

    let filter = FilterExec::try_new(pred, input)?.with_default_selectivity(50)?;
    let filter: Arc<dyn ExecutionPlan> = Arc::new(filter);

    let mut builder = GraphBuilder::default();
    let _ = builder.visit_plan(filter.clone())?;

    assert_eq!(builder.graph.relation_count(), 1);

    let rel = &builder.graph.relations[0];
    // Keep FilterExec as the boundary leaf (filter-boundary strategy).
    assert_eq!(rel.plan.name(), "FilterExec");

    // Statistics should reflect the estimated selectivity.
    match rel.statistics.num_rows {
        datafusion::common::stats::Precision::Inexact(n) => assert_eq!(n, 1),
        #[expect(clippy::panic)]
        other => panic!("expected Inexact(1) filtered stats, got {other:?}"),
    }

    // Penalize initial cardinality by default_selectivity (50% here).
    assert!(
        (rel.initial_cardinality - 0.5).abs() < 1e-9,
        "expected initial_cardinality ~= 0.5, got {}",
        rel.initial_cardinality
    );
    assert!(
        (rel.base_cardinality - 1.0).abs() < 1e-9,
        "expected base_cardinality ~= 1.0, got {}",
        rel.base_cardinality
    );

    Ok(())
}

#[test]
fn grouped_leaf_uses_the_registry_output_cardinality() -> Result<()> {
    use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy};

    let input = crate::statistics::tests::table("t", 1000, &[20, 10]);
    let schema = input.schema();
    let groups = PhysicalGroupBy::new_single(vec![
        (Arc::new(Column::new("t0", 0)), "key".to_string()),
        (Arc::new(Column::new("t1", 1)), "other".to_string()),
    ]);
    let aggregate = Arc::new(AggregateExec::try_new(
        AggregateMode::Single,
        groups,
        vec![],
        vec![],
        input,
        schema,
    )?);
    let mut builder = GraphBuilder::default()
        .with_statistics_registry(Some(crate::statistics::statistics_registry()));
    let projection = ProjectionExec::try_new(
        vec![(
            Arc::new(Column::new("other", 1)) as Arc<dyn PhysicalExpr>,
            "keep".to_string(),
        )],
        aggregate,
    )?;
    builder.create_relation_node(Arc::new(projection))?;
    let rel = &builder.graph.relations[0];
    assert_eq!(rel.initial_cardinality, 200.0);
    assert_eq!(rel.statistics.num_rows.get_value(), Some(&200));
    assert_eq!(rel.statistics.column_statistics.len(), 1);
    Ok(())
}

#[test]
fn test_filter_leaf_takes_the_statistics_registry_selectivity() -> Result<()> {
    // Two columns over the same range: the registry estimates `a < b` to keep half the rows,
    // where interval analysis keeps nearly all of them.
    let input = crate::statistics::tests::table("t", 1000, &[100, 100]);
    let pred: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
        Arc::new(Column::new("t0", 0)),
        Operator::Lt,
        Arc::new(Column::new("t1", 1)),
    ));
    let filter: Arc<dyn ExecutionPlan> = Arc::new(FilterExec::try_new(pred, input)?);

    let mut builder = GraphBuilder::default()
        .with_statistics_registry(Some(crate::statistics::statistics_registry()));
    let _ = builder.visit_plan(filter)?;

    let rel = &builder.graph.relations[0];
    assert!(
        (rel.initial_cardinality - 500.0).abs() < 1e-9,
        "expected initial_cardinality ~= 500, got {}",
        rel.initial_cardinality
    );
    assert!((rel.base_cardinality - 1000.0).abs() < 1e-9);
    Ok(())
}

#[test]
fn test_penetrate_complex_plan_structure() -> Result<()> {
    use datafusion::common::NullEquality;
    use datafusion::physical_plan::joins::PartitionMode;

    let mut builder = GraphBuilder::default();

    // Create three base relations for complex join testing
    let schema1 = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("name", DataType::Utf8, false),
    ]));
    let schema2 = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("value", DataType::Int32, false),
    ]));
    let schema3 = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("category", DataType::Utf8, false),
    ]));

    let table1 = Arc::new(EmptyExec::new(schema1.clone()));
    let table2 = Arc::new(EmptyExec::new(schema2.clone()));
    let table3 = Arc::new(EmptyExec::new(schema3.clone()));

    // Create first join: table1 ⋈ table2
    let left_col1 = Arc::new(Column::new("id", 0)) as Arc<dyn PhysicalExpr>;
    let right_col1 = Arc::new(Column::new("id", 0)) as Arc<dyn PhysicalExpr>;
    let on_conditions1 = vec![(left_col1, right_col1)];

    let join1 = Arc::new(HashJoinExec::try_new(
        table1,
        table2,
        on_conditions1,
        None,
        &JoinType::Inner,
        None,
        PartitionMode::Auto,
        NullEquality::NullEqualsNothing,
        false, // null_aware
    )?);

    // Create second join: (table1 ⋈ table2) ⋈ table3
    let left_col2 = Arc::new(Column::new("id", 0)) as Arc<dyn PhysicalExpr>;
    let right_col2 = Arc::new(Column::new("id", 0)) as Arc<dyn PhysicalExpr>;
    let on_conditions2 = vec![(left_col2, right_col2)];

    let join2 = Arc::new(HashJoinExec::try_new(
        join1,
        table3,
        on_conditions2,
        None,
        &JoinType::Inner,
        None,
        PartitionMode::Auto,
        NullEquality::NullEqualsNothing,
        false, // null_aware
    )?);

    let result = builder.build(join2)?;

    // Should find the joins and return a graph with multiple relations
    assert!(
        result.is_some(),
        "Should find reorderable joins in complex plan"
    );

    let (graph, _column_map) = match result {
        Some(result) => result,
        None => unreachable!("Should have reorderable joins in test"),
    };

    // Should have 3 relations (table1, table2, table3)
    assert_eq!(graph.relation_count(), 3, "Should find 3 base relations");

    // Should have the 2 join edges and the one they imply, table2.id = table3.id
    assert_eq!(graph.edges.len(), 3, "Should find 3 join edges");

    Ok(())
}

#[test]
fn test_builder_splits_multi_pair_join_into_binary_edges() -> Result<()> {
    use datafusion::common::NullEquality;
    use datafusion::physical_plan::joins::PartitionMode;

    let mut builder = GraphBuilder::default();

    // Each table has a single column "id" to keep join key construction simple.
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));

    let t1 = Arc::new(EmptyExec::new(schema.clone()));
    let t2 = Arc::new(EmptyExec::new(schema.clone()));
    let t3 = Arc::new(EmptyExec::new(schema.clone()));
    let t4 = Arc::new(EmptyExec::new(schema.clone()));

    // Join t1 ⋈ t2 on id = id
    let join12 = Arc::new(HashJoinExec::try_new(
        t1,
        t2,
        vec![(
            Arc::new(Column::new("id", 0)) as Arc<dyn PhysicalExpr>,
            Arc::new(Column::new("id", 0)) as Arc<dyn PhysicalExpr>,
        )],
        None,
        &JoinType::Inner,
        None,
        PartitionMode::Auto,
        NullEquality::NullEqualsNothing,
        false, // null_aware
    )?);

    // Join t3 ⋈ t4 on id = id
    let join34 = Arc::new(HashJoinExec::try_new(
        t3,
        t4,
        vec![(
            Arc::new(Column::new("id", 0)) as Arc<dyn PhysicalExpr>,
            Arc::new(Column::new("id", 0)) as Arc<dyn PhysicalExpr>,
        )],
        None,
        &JoinType::Inner,
        None,
        PartitionMode::Auto,
        NullEquality::NullEqualsNothing,
        false, // null_aware
    )?);

    // Root join: (t1 ⋈ t2) ⋈ (t3 ⋈ t4) with two independent equi predicates:
    // - t1.id = t3.id  (left index 0, right index 0)
    // - t2.id = t4.id  (left index 1, right index 1)
    //
    // GraphBuilder should emit two *binary* edges ({t1,t3} and {t2,t4}),
    // not a single hyperedge {t1,t2,t3,t4}.
    let root = Arc::new(HashJoinExec::try_new(
        join12,
        join34,
        vec![
            (
                Arc::new(Column::new("id", 0)) as Arc<dyn PhysicalExpr>,
                Arc::new(Column::new("id", 0)) as Arc<dyn PhysicalExpr>,
            ),
            (
                Arc::new(Column::new("id", 1)) as Arc<dyn PhysicalExpr>,
                Arc::new(Column::new("id", 1)) as Arc<dyn PhysicalExpr>,
            ),
        ],
        None,
        &JoinType::Inner,
        None,
        PartitionMode::Auto,
        NullEquality::NullEqualsNothing,
        false, // null_aware
    )?);

    let (graph, _map) = builder
        .build(root)?
        .ok_or_else(|| DataFusionError::Internal("expected Some(graph)".to_string()))?;

    assert_eq!(graph.relation_count(), 4);

    // We expect:
    // - edge {0,1} from join12
    // - edge {2,3} from join34
    // - edges {0,2} and {1,3} from the root join's two predicates
    // - edges {0,3} and {1,2}, which they imply: every id is equal
    assert_eq!(graph.edges.len(), 6);

    assert!(
        graph.edges.iter().all(|e| e.join_set.cardinality() <= 2),
        "expected all edges to be binary (no hyperedge) for this plan"
    );

    let s02 = JoinSet::from_iter([0, 2])?;
    let s13 = JoinSet::from_iter([1, 3])?;
    assert!(
        graph.edges.iter().any(|e| e.join_set == s02),
        "expected an edge connecting relations {{0,2}}"
    );
    assert!(
        graph.edges.iter().any(|e| e.join_set == s13),
        "expected an edge connecting relations {{1,3}}"
    );

    Ok(())
}

#[test]
fn test_builder_keeps_true_multi_relation_predicate_as_hyperedge() -> Result<()> {
    use datafusion::common::{JoinSide, NullEquality};
    use datafusion::physical_plan::joins::PartitionMode;
    use datafusion::physical_plan::joins::utils::{ColumnIndex, JoinFilter};

    let mut builder = GraphBuilder::default();

    // Three base relations with distinct column names to avoid name ambiguity.
    let schema_a = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
    let schema_b = Arc::new(Schema::new(vec![Field::new("b", DataType::Int32, false)]));
    let schema_c = Arc::new(Schema::new(vec![Field::new("c", DataType::Int32, false)]));

    let t1 = Arc::new(EmptyExec::new(schema_a.clone()));
    let t2 = Arc::new(EmptyExec::new(schema_b.clone()));
    let t3 = Arc::new(EmptyExec::new(schema_c.clone()));

    // Join t1 ⋈ t2 on a = b
    let join12 = Arc::new(HashJoinExec::try_new(
        t1,
        t2,
        vec![(
            Arc::new(Column::new("a", 0)) as Arc<dyn PhysicalExpr>,
            Arc::new(Column::new("b", 0)) as Arc<dyn PhysicalExpr>,
        )],
        None,
        &JoinType::Inner,
        None,
        PartitionMode::Auto,
        NullEquality::NullEqualsNothing,
        false, // null_aware
    )?);

    // Root join: (t1 ⋈ t2) ⋈ t3 on a = c, plus a filter that depends on all 3 relations:
    // (a + b) > c
    //
    // This conjunct cannot be split into binary predicates, so GraphBuilder must keep it as a
    // hyperedge with join_set {t1,t2,t3}.
    let filter_column_indices = vec![
        ColumnIndex {
            side: JoinSide::Left,
            index: 0, // a
        },
        ColumnIndex {
            side: JoinSide::Left,
            index: 1, // b
        },
        ColumnIndex {
            side: JoinSide::Right,
            index: 0, // c
        },
    ];

    let filter_expr: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
        Arc::new(BinaryExpr::new(
            Arc::new(Column::new("a", 0)),
            Operator::Plus,
            Arc::new(Column::new("b", 1)),
        )),
        Operator::Gt,
        Arc::new(Column::new("c", 2)),
    ));

    let filter_schema = Arc::new(Schema::new(vec![
        join12.schema().field(0).clone(),
        join12.schema().field(1).clone(),
        schema_c.field(0).clone(),
    ]));

    let join_filter = JoinFilter::new(filter_expr, filter_column_indices, filter_schema);

    let root = Arc::new(HashJoinExec::try_new(
        join12,
        t3,
        vec![(
            Arc::new(Column::new("a", 0)) as Arc<dyn PhysicalExpr>,
            Arc::new(Column::new("c", 0)) as Arc<dyn PhysicalExpr>,
        )],
        Some(join_filter),
        &JoinType::Inner,
        None,
        PartitionMode::Auto,
        NullEquality::NullEqualsNothing,
        false, // null_aware
    )?);

    let (graph, _map) = builder
        .build(root)?
        .ok_or_else(|| DataFusionError::Internal("expected Some(graph)".to_string()))?;

    assert_eq!(graph.relation_count(), 3);

    // Ensure we have at least one hyperedge with 3 relations.
    assert!(
        graph.edges.iter().any(|e| e.join_set.cardinality() == 3),
        "expected a 3-relation hyperedge from the (a + b) > c predicate"
    );

    Ok(())
}

#[test]
fn test_visit_inner_join_applies_hash_join_projection() -> Result<()> {
    use datafusion::common::NullEquality;
    use datafusion::logical_expr::JoinType;
    use datafusion::physical_plan::joins::PartitionMode;

    let mut builder = GraphBuilder::default();

    // Two base relations, each with 2 columns, to test projection reorder/drop.
    let schema_left = Arc::new(Schema::new(vec![
        Field::new("l0", DataType::Int32, false),
        Field::new("l1", DataType::Int32, false),
    ]));
    let schema_right = Arc::new(Schema::new(vec![
        Field::new("r0", DataType::Int32, false),
        Field::new("r1", DataType::Int32, false),
    ]));

    let left_plan = Arc::new(EmptyExec::new(schema_left.clone()));
    let right_plan = Arc::new(EmptyExec::new(schema_right.clone()));

    // Join on l0 = r0
    let on_conditions = vec![(
        Arc::new(Column::new("l0", 0)) as Arc<dyn PhysicalExpr>,
        Arc::new(Column::new("r0", 0)) as Arc<dyn PhysicalExpr>,
    )];

    // Projection selects [r1, l0, r0] from the join output:
    // join output (no projection) would be [l0, l1, r0, r1]
    let projection = Some(vec![3usize, 0usize, 2usize]);

    let join_plan = Arc::new(HashJoinExec::try_new(
        left_plan,
        right_plan,
        on_conditions,
        None,
        &JoinType::Inner,
        projection,
        PartitionMode::Auto,
        NullEquality::NullEqualsNothing,
        false, // null_aware
    )?);

    let output_map = builder.visit_hash_join(&join_plan)?;

    // After applying projection [3,0,2], output_map should have length 3.
    assert_eq!(output_map.len(), 3);

    // The first projected column is r1, which is stable (relation 1, col 1).
    match &output_map[0] {
        ColumnMapEntry::Stable {
            relation_id,
            column_index,
        } => {
            assert_eq!(*relation_id, 1);
            assert_eq!(*column_index, 1);
        }
        _ => unreachable!("expected Stable for projected r1"),
    }

    // Second is l0 => (relation 0, col 0)
    match &output_map[1] {
        ColumnMapEntry::Stable {
            relation_id,
            column_index,
        } => {
            assert_eq!(*relation_id, 0);
            assert_eq!(*column_index, 0);
        }
        _ => unreachable!("expected Stable for projected l0"),
    }

    // Third is r0 => (relation 1, col 0)
    match &output_map[2] {
        ColumnMapEntry::Stable {
            relation_id,
            column_index,
        } => {
            assert_eq!(*relation_id, 1);
            assert_eq!(*column_index, 0);
        }
        _ => unreachable!("expected Stable for projected r0"),
    }

    Ok(())
}

#[test]
fn test_visit_sort_merge_join_is_treated_as_boundary_leaf() -> Result<()> {
    use datafusion::common::NullEquality;
    use datafusion::physical_expr::expressions::Column;
    use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};
    use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode, SortMergeJoinExec};

    // Two base relations joined by a SortMergeJoinExec. JoinReorder must treat
    // SortMergeJoinExec as an opaque boundary leaf (no descent), regardless of how its
    // join type is set. Wrap it under a HashJoinExec so we get one reorderable join
    // node plus the SMJ sub-tree as a single relation node.
    let smj_left_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
    let smj_right_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
    let smj_left = Arc::new(EmptyExec::new(smj_left_schema.clone()));
    let smj_right = Arc::new(EmptyExec::new(smj_right_schema.clone()));

    let smj_on = vec![(
        Arc::new(Column::new("id", 0)) as Arc<dyn PhysicalExpr>,
        Arc::new(Column::new("id", 0)) as Arc<dyn PhysicalExpr>,
    )];
    let sort_options = vec![datafusion::arrow::compute::SortOptions::default()];
    let smj = Arc::new(SortMergeJoinExec::try_new(
        smj_left,
        smj_right,
        smj_on,
        None,
        JoinType::Inner,
        sort_options,
        NullEquality::NullEqualsNothing,
    )?) as Arc<dyn ExecutionPlan>;

    // Outer HashJoinExec joining the SMJ output to a third base relation.
    let outer_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
    let outer_right = Arc::new(EmptyExec::new(outer_schema.clone()));

    let outer_on = vec![(
        Arc::new(Column::new("id", 0)) as Arc<dyn PhysicalExpr>,
        Arc::new(Column::new("id", 0)) as Arc<dyn PhysicalExpr>,
    )];
    let outer = Arc::new(HashJoinExec::try_new(
        smj,
        outer_right,
        outer_on,
        None,
        &JoinType::Inner,
        None,
        PartitionMode::Auto,
        NullEquality::NullEqualsNothing,
        false,
    )?) as Arc<dyn ExecutionPlan>;

    let mut builder = GraphBuilder::default();
    let result = builder.build(outer)?;
    let (graph, _) = result.ok_or_else(|| {
        DataFusionError::Internal(
            "expected reorderable region rooted at outer hash join".to_string(),
        )
    })?;

    // Two relations: the SMJ sub-tree as one leaf, and the third table as another.
    assert_eq!(
        graph.relation_count(),
        2,
        "SortMergeJoinExec sub-tree must collapse into a single boundary leaf"
    );
    assert_eq!(graph.edges.len(), 1);

    // Silence unused-import warning from LexOrdering/PhysicalSortExpr in newer datafusion
    let _ = std::marker::PhantomData::<(LexOrdering, PhysicalSortExpr)>;
    Ok(())
}
