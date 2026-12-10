use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::common::{NullEquality, Statistics};
use datafusion::logical_expr::{JoinType, Operator};
use datafusion::physical_expr::expressions::{BinaryExpr, Column};
use datafusion::physical_plan::empty::EmptyExec;

use super::*;
use crate::join_reorder::graph::{JoinEdge, QueryGraph, RelationNode};
use crate::join_reorder::join_set::{JoinSet, JoinSetMap};

fn create_test_graph() -> QueryGraph {
    let mut graph = QueryGraph::new();
    let schema = Arc::new(Schema::new(vec![Field::new(
        "col1",
        DataType::Int32,
        false,
    )]));

    let plan = Arc::new(EmptyExec::new(schema.clone()));
    let relation = RelationNode::new(plan, 0, 1000.0, 1000.0, Statistics::new_unknown(&schema));
    graph.add_relation(relation);

    graph
}

fn create_test_graph_with_relations(count: usize) -> QueryGraph {
    let mut graph = QueryGraph::new();
    let schema = Arc::new(Schema::new(vec![Field::new(
        "col1",
        DataType::Int32,
        false,
    )]));

    for relation_id in 0..count {
        let plan = Arc::new(EmptyExec::new(schema.clone()));
        let relation = RelationNode::new(
            plan,
            relation_id,
            1000.0,
            1000.0,
            Statistics::new_unknown(&schema),
        );
        graph.add_relation(relation);
    }

    graph
}

fn add_test_edge(graph: &mut QueryGraph, left: usize, right: usize) -> Result<usize> {
    let left_name = StableColumn::format_stable_name(left, 0);
    let right_name = StableColumn::format_stable_name(right, 0);
    let filter = Arc::new(BinaryExpr::new(
        Arc::new(Column::new(&left_name, 0)) as Arc<dyn PhysicalExpr>,
        Operator::Eq,
        Arc::new(Column::new(&right_name, 0)) as Arc<dyn PhysicalExpr>,
    )) as Arc<dyn PhysicalExpr>;
    let edge_index = graph.edges.len();
    graph.add_edge(JoinEdge::new(
        JoinSet::new_singleton(left)?,
        JoinSet::new_singleton(right)?,
        filter,
        JoinType::Inner,
        vec![],
    ))?;
    Ok(edge_index)
}

#[test]
fn test_reconstructor_creation() {
    let dp_table = JoinSetMap::default();
    let graph = QueryGraph::new();
    let reconstructor = PlanReconstructor::new(&dp_table, &graph);
    assert!(reconstructor.plan_cache.is_empty());
}

#[test]
fn test_reconstruct_leaf() -> Result<()> {
    let mut dp_table = JoinSetMap::default();
    let graph = create_test_graph();
    let leaf_plan = Arc::new(DPPlan::new_leaf(0, 1000.0)?);
    dp_table.insert(leaf_plan.join_set, leaf_plan.clone());

    let mut reconstructor = PlanReconstructor::new(&dp_table, &graph);
    let result = reconstructor.reconstruct(&leaf_plan);

    assert!(result.is_ok());
    Ok(())
}

#[test]
fn test_validate_reconstruction_plan_rejects_missing_edge() -> Result<()> {
    let mut graph = create_test_graph_with_relations(3);
    let edge_01 = add_test_edge(&mut graph, 0, 1)?;
    let _edge_12 = add_test_edge(&mut graph, 1, 2)?;

    let leaf0 = Arc::new(DPPlan::new_leaf(0, 1000.0)?);
    let leaf1 = Arc::new(DPPlan::new_leaf(1, 1000.0)?);
    let leaf2 = Arc::new(DPPlan::new_leaf(2, 1000.0)?);
    let set0 = JoinSet::new_singleton(0)?;
    let set1 = JoinSet::new_singleton(1)?;
    let set2 = JoinSet::new_singleton(2)?;
    let join01 = Arc::new(DPPlan::new_join(set0, set1, vec![edge_01], 100.0, 1000.0));
    let root = Arc::new(DPPlan::new_join(set0 | set1, set2, vec![], 200.0, 1000.0));

    let mut dp_table = JoinSetMap::default();
    dp_table.insert(set0, leaf0);
    dp_table.insert(set1, leaf1);
    dp_table.insert(set2, leaf2);
    dp_table.insert(set0 | set1, join01);
    dp_table.insert(root.join_set, root.clone());

    let reconstructor = PlanReconstructor::new(&dp_table, &graph);
    let err = match reconstructor.validate_reconstruction_plan(&root) {
        Ok(()) => {
            return Err(DataFusionError::Internal(
                "missing edge should be rejected".to_string(),
            ));
        }
        Err(err) => err,
    };
    assert!(
        err.to_string().contains("expected exactly once"),
        "unexpected error: {err}"
    );
    Ok(())
}

#[test]
fn test_hash_join_respects_dp_physical_order() -> Result<()> {
    // DP, not reconstruction, is responsible for choosing the HashJoinExec left/build side.

    let schema_a = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
    let schema_b = Arc::new(Schema::new(vec![Field::new("b", DataType::Int32, false)]));

    let plan_a: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(schema_a.clone()));
    let plan_b: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(schema_b.clone()));

    let mut graph = QueryGraph::new();
    graph.add_relation(RelationNode::new(
        plan_a,
        0,
        1_000_000.0,
        1_000_000.0,
        Statistics::new_unknown(&schema_a),
    ));
    graph.add_relation(RelationNode::new(
        plan_b,
        1,
        10.0,
        10.0,
        Statistics::new_unknown(&schema_b),
    ));

    let filter: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
        Arc::new(Column::new("R0.C0", 0)),
        Operator::Eq,
        Arc::new(Column::new("R1.C0", 0)),
    ));
    graph.add_edge(JoinEdge::new(
        JoinSet::new_singleton(0)?,
        JoinSet::new_singleton(1)?,
        filter,
        JoinType::Inner,
        vec![(
            StableColumn {
                relation_id: 0,
                column_index: 0,
                name: "R0.C0".to_string(),
            },
            StableColumn {
                relation_id: 1,
                column_index: 0,
                name: "R1.C0".to_string(),
            },
        )],
    ))?;

    // Build a DP table where the solver chose left={0}, right={1}.
    // Reconstructor must respect that physical order.
    let mut dp_table: JoinSetMap<Arc<DPPlan>> = JoinSetMap::default();
    let leaf0 = Arc::new(DPPlan::new_leaf(0, 1_000_000.0)?);
    let leaf1 = Arc::new(DPPlan::new_leaf(1, 10.0)?);
    dp_table.insert(leaf0.join_set, leaf0);
    dp_table.insert(leaf1.join_set, leaf1);

    let root = Arc::new(DPPlan::new_join(
        JoinSet::new_singleton(0)?,
        JoinSet::new_singleton(1)?,
        vec![0],
        0.0,
        10.0,
    ));
    dp_table.insert(root.join_set, root.clone());

    let mut reconstructor = PlanReconstructor::new(&dp_table, &graph);
    let (plan, _map) = reconstructor.reconstruct(&root)?;
    #[expect(clippy::expect_used)]
    let hj = plan
        .downcast_ref::<HashJoinExec>()
        .expect("expected HashJoinExec");

    assert_eq!(hj.left.schema().fields()[0].name(), "a");
    assert_eq!(hj.right.schema().fields()[0].name(), "b");

    Ok(())
}

#[test]
fn test_hash_join_build_side_keeps_order_when_cardinality_equal() -> Result<()> {
    // When cardinalities are equal, keep the DP plan's original left/right assignment.
    let schema_a = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
    let schema_b = Arc::new(Schema::new(vec![Field::new("b", DataType::Int32, false)]));

    let plan_a: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(schema_a.clone()));
    let plan_b: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(schema_b.clone()));

    let mut graph = QueryGraph::new();
    graph.add_relation(RelationNode::new(
        plan_a,
        0,
        100.0,
        100.0,
        Statistics::new_unknown(&schema_a),
    ));
    graph.add_relation(RelationNode::new(
        plan_b,
        1,
        100.0,
        100.0,
        Statistics::new_unknown(&schema_b),
    ));

    let filter: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
        Arc::new(Column::new("R0.C0", 0)),
        Operator::Eq,
        Arc::new(Column::new("R1.C0", 0)),
    ));
    graph.add_edge(JoinEdge::new(
        JoinSet::new_singleton(0)?,
        JoinSet::new_singleton(1)?,
        filter,
        JoinType::Inner,
        vec![(
            StableColumn {
                relation_id: 0,
                column_index: 0,
                name: "R0.C0".to_string(),
            },
            StableColumn {
                relation_id: 1,
                column_index: 0,
                name: "R1.C0".to_string(),
            },
        )],
    ))?;

    let mut dp_table: JoinSetMap<Arc<DPPlan>> = JoinSetMap::default();
    let leaf0 = Arc::new(DPPlan::new_leaf(0, 100.0)?);
    let leaf1 = Arc::new(DPPlan::new_leaf(1, 100.0)?);
    dp_table.insert(leaf0.join_set, leaf0);
    dp_table.insert(leaf1.join_set, leaf1);

    let root = Arc::new(DPPlan::new_join(
        JoinSet::new_singleton(0)?,
        JoinSet::new_singleton(1)?,
        vec![0],
        0.0,
        100.0,
    ));
    dp_table.insert(root.join_set, root.clone());

    let mut reconstructor = PlanReconstructor::new(&dp_table, &graph);
    let (plan, _map) = reconstructor.reconstruct(&root)?;
    #[expect(clippy::expect_used)]
    let hj = plan
        .downcast_ref::<HashJoinExec>()
        .expect("expected HashJoinExec");

    assert_eq!(hj.left.schema().fields()[0].name(), "a");
    assert_eq!(hj.right.schema().fields()[0].name(), "b");

    Ok(())
}

#[test]
fn test_hash_join_preserves_null_equality() -> Result<()> {
    let schema_a = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, true)]));
    let schema_b = Arc::new(Schema::new(vec![Field::new("b", DataType::Int32, true)]));

    let plan_a: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(schema_a.clone()));
    let plan_b: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(schema_b.clone()));

    let mut graph = QueryGraph::new();
    graph.add_relation(RelationNode::new(
        plan_a,
        0,
        100.0,
        100.0,
        Statistics::new_unknown(&schema_a),
    ));
    graph.add_relation(RelationNode::new(
        plan_b,
        1,
        100.0,
        100.0,
        Statistics::new_unknown(&schema_b),
    ));

    let filter: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
        Arc::new(Column::new("R0.C0", 0)),
        Operator::Eq,
        Arc::new(Column::new("R1.C0", 0)),
    ));
    let mut edge = JoinEdge::new(
        JoinSet::new_singleton(0)?,
        JoinSet::new_singleton(1)?,
        filter,
        JoinType::Inner,
        vec![(
            StableColumn {
                relation_id: 0,
                column_index: 0,
                name: "R0.C0".to_string(),
            },
            StableColumn {
                relation_id: 1,
                column_index: 0,
                name: "R1.C0".to_string(),
            },
        )],
    );
    edge.null_equality = NullEquality::NullEqualsNull;
    graph.add_edge(edge)?;

    let mut dp_table: JoinSetMap<Arc<DPPlan>> = JoinSetMap::default();
    let leaf0 = Arc::new(DPPlan::new_leaf(0, 100.0)?);
    let leaf1 = Arc::new(DPPlan::new_leaf(1, 100.0)?);
    dp_table.insert(leaf0.join_set, leaf0);
    dp_table.insert(leaf1.join_set, leaf1);

    let root = Arc::new(DPPlan::new_join(
        JoinSet::new_singleton(0)?,
        JoinSet::new_singleton(1)?,
        vec![0],
        0.0,
        100.0,
    ));
    dp_table.insert(root.join_set, root.clone());

    let mut reconstructor = PlanReconstructor::new(&dp_table, &graph);
    let (plan, _) = reconstructor.reconstruct(&root)?;
    #[expect(clippy::expect_used)]
    let hj = plan
        .downcast_ref::<HashJoinExec>()
        .expect("expected HashJoinExec");

    assert_eq!(hj.null_equality(), NullEquality::NullEqualsNull);
    Ok(())
}

#[test]
fn test_reconstruct_join_missing_subplans() {
    let dp_table = JoinSetMap::default(); // Empty table
    let graph = create_test_graph();

    let left_set = JoinSet::new_singleton(0).unwrap();
    let right_set = JoinSet::new_singleton(1).unwrap();
    let join_plan = Arc::new(DPPlan::new_join(
        left_set,
        right_set,
        vec![0],
        2000.0,
        500.0,
    ));

    let mut reconstructor = PlanReconstructor::new(&dp_table, &graph);
    let result = reconstructor.reconstruct(&join_plan);
    assert!(result.is_err());

    // Should return Internal error about missing subplan
    if let Err(DataFusionError::Internal(_)) = result {
        // Expected error type
    } else {
        unreachable!("Expected Internal error about missing subplan");
    }
}

#[test]
fn test_clear_cache() {
    let dp_table = JoinSetMap::default();
    let graph = QueryGraph::new();
    let mut reconstructor = PlanReconstructor::new(&dp_table, &graph);

    // Add some cache items (simulated)
    let schema = Arc::new(Schema::new(vec![Field::new(
        "col1",
        DataType::Int32,
        false,
    )]));
    let plan = Arc::new(EmptyExec::new(schema));
    let column_map = vec![];
    let join_set = JoinSet::new_singleton(0).unwrap();
    reconstructor
        .plan_cache
        .insert(join_set, (plan, column_map));

    assert!(!reconstructor.plan_cache.is_empty());

    reconstructor.clear_cache();
    assert!(reconstructor.plan_cache.is_empty());
}

#[test]
fn test_analyze_predicate_dependencies_handles_expression_column() -> Result<()> {
    // Regression test: if a join filter references a derived/projection column
    // (ColumnMapEntry::Expression), dependency analysis must still include the base relations
    // the expression ultimately depends on. Otherwise filters may be applied too early.

    use datafusion::logical_expr::Operator;
    use datafusion::physical_expr::expressions::{BinaryExpr, Column};

    // Left plan has a derived column in its output schema
    let left_schema = Arc::new(Schema::new(vec![Field::new(
        "derived_col",
        DataType::Int32,
        false,
    )]));
    let left_plan: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(left_schema.clone()));

    // Right plan is some other relation with at least one output column
    let right_schema = Arc::new(Schema::new(vec![Field::new("c", DataType::Int32, false)]));
    let right_plan: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(right_schema.clone()));

    // The derived column is defined as an expression over a base column from relation 0.
    // The `input_map` represents the schema context for that expression.
    let input_map: ColumnMap = vec![ColumnMapEntry::Stable {
        relation_id: 0,
        column_index: 0,
    }];
    let derived_expr: Arc<dyn PhysicalExpr> = Arc::new(Column::new("base_a", 0));
    let left_map: ColumnMap = vec![ColumnMapEntry::Expression {
        expr: derived_expr,
        input_map,
    }];

    // Right side column map: a stable column from relation 1
    let right_map: ColumnMap = vec![ColumnMapEntry::Stable {
        relation_id: 1,
        column_index: 0,
    }];

    // Predicate: derived_col > R1.C0
    // The stable reference ensures we also pick up relation 1 as a dependency.
    let pred: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
        Arc::new(Column::new("derived_col", 0)),
        Operator::Gt,
        Arc::new(Column::new("R1.C0", 0)),
    ));

    let dp_table = JoinSetMap::default();
    let graph = QueryGraph::new();
    let reconstructor = PlanReconstructor::new(&dp_table, &graph);
    let deps = reconstructor.analyze_predicate_dependencies(
        &pred,
        &left_map,
        &right_map,
        &left_plan,
        &right_plan,
    )?;

    // Must include both relation 0 (from Expression input_map) and relation 1 (stable name).
    assert!(deps.iter().any(|r| r == 0));
    assert!(deps.iter().any(|r| r == 1));
    Ok(())
}

#[test]
fn test_analyze_predicate_dependencies_ambiguous_left_name_fails() -> Result<()> {
    let left_schema = Arc::new(Schema::new(vec![
        Field::new("dup", DataType::Int32, false),
        Field::new("dup", DataType::Int32, false),
    ]));
    let right_schema = Arc::new(Schema::new(vec![Field::new("r", DataType::Int32, false)]));
    let left_plan: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(left_schema.clone()));
    let right_plan: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(right_schema.clone()));

    let left_map: ColumnMap = vec![
        ColumnMapEntry::Stable {
            relation_id: 0,
            column_index: 0,
        },
        ColumnMapEntry::Stable {
            relation_id: 0,
            column_index: 1,
        },
    ];
    let right_map: ColumnMap = vec![ColumnMapEntry::Stable {
        relation_id: 1,
        column_index: 0,
    }];

    let pred: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
        Arc::new(Column::new("dup", 0)),
        Operator::Gt,
        Arc::new(Column::new("R1.C0", 0)),
    ));

    let dp_table = JoinSetMap::default();
    let graph = QueryGraph::new();
    let reconstructor = PlanReconstructor::new(&dp_table, &graph);
    let res = reconstructor.analyze_predicate_dependencies(
        &pred,
        &left_map,
        &right_map,
        &left_plan,
        &right_plan,
    );
    assert!(
        res.is_err(),
        "expected duplicate left-name dependency to error"
    );
    Ok(())
}

#[test]
fn test_build_join_filter_ambiguous_name_fails() -> Result<()> {
    // Regression test: name-based fallback in join filter reconstruction must not silently
    // bind to the wrong side when a column name exists in both left and right inputs.

    use datafusion::logical_expr::{JoinType, Operator};
    use datafusion::physical_expr::expressions::{BinaryExpr, Column};

    use crate::join_reorder::graph::{JoinEdge, StableColumn};

    // Both sides have a field named "id"
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
    let left_plan: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(schema.clone()));
    let right_plan: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(schema.clone()));

    // Maps are stable so stable-name resolution would work, but we intentionally
    // construct a non-stable filter column name "id" to trigger fallback-by-name.
    let left_map: ColumnMap = vec![ColumnMapEntry::Stable {
        relation_id: 0,
        column_index: 0,
    }];
    let right_map: ColumnMap = vec![ColumnMapEntry::Stable {
        relation_id: 1,
        column_index: 0,
    }];

    // Edge: equi pair R0.C0 = R1.C0 plus a non-equi filter (id > id) with non-stable names.
    let mut graph = QueryGraph::new();
    let dummy_schema = Arc::new(Schema::new(vec![Field::new("col", DataType::Int32, false)]));
    let dummy_plan: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(dummy_schema.clone()));
    graph.add_relation(RelationNode::new(
        dummy_plan.clone(),
        0,
        1000.0,
        1000.0,
        Statistics::new_unknown(&dummy_schema),
    ));
    graph.add_relation(RelationNode::new(
        dummy_plan,
        1,
        1000.0,
        1000.0,
        Statistics::new_unknown(&dummy_schema),
    ));

    let equi_pairs = vec![(
        StableColumn {
            relation_id: 0,
            column_index: 0,
            name: "id".to_string(),
        },
        StableColumn {
            relation_id: 1,
            column_index: 0,
            name: "id".to_string(),
        },
    )];
    let non_equi: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
        Arc::new(Column::new("id", 0)),
        Operator::Gt,
        Arc::new(Column::new("id", 0)),
    ));
    // Make filter include an equi condition too (so build_join_filter will strip it),
    // but keep the non-equi part ambiguous.
    let filter: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
        Arc::new(BinaryExpr::new(
            Arc::new(Column::new("R0.C0", 0)),
            Operator::Eq,
            Arc::new(Column::new("R1.C0", 0)),
        )),
        Operator::And,
        non_equi,
    ));
    graph.add_edge(JoinEdge::new(
        JoinSet::new_singleton(0)?,
        JoinSet::new_singleton(1)?,
        filter,
        JoinType::Inner,
        equi_pairs,
    ))?;

    let dp_table = JoinSetMap::default();
    let mut reconstructor = PlanReconstructor::new(&dp_table, &graph);
    let res = reconstructor.build_join_filter(
        &[0],
        &left_map,
        &right_map,
        &left_plan,
        &right_plan,
        JoinSet::new_singleton(0)?,
        JoinSet::new_singleton(1)?,
    );

    assert!(res.is_err(), "expected ambiguous-name join filter to error");
    Ok(())
}

#[test]
fn test_rewrite_expr_to_output_schema_ambiguous_output_name_fails() -> Result<()> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("dup", DataType::Int32, false),
        Field::new("dup", DataType::Int32, false),
    ]));
    let plan: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(schema.clone()));
    let output_map: ColumnMap = vec![
        ColumnMapEntry::Stable {
            relation_id: 0,
            column_index: 0,
        },
        ColumnMapEntry::Stable {
            relation_id: 1,
            column_index: 0,
        },
    ];

    let expr: Arc<dyn PhysicalExpr> = Arc::new(Column::new("dup", 0));
    let dp_table = JoinSetMap::default();
    let graph = QueryGraph::new();
    let reconstructor = PlanReconstructor::new(&dp_table, &graph);
    let res = reconstructor.rewrite_expr_to_output_schema(&expr, &plan, &output_map);
    assert!(
        res.is_err(),
        "expected ambiguous output-name rewrite to error"
    );
    Ok(())
}

#[test]
fn test_reconstruct_cartesian_product_uses_cross_join_exec() -> Result<()> {
    // Build a graph with 3 relations, but only one join edge between (0,1).
    // Greedy solver will introduce a cartesian join to connect relation 2.

    use datafusion::logical_expr::JoinType;
    use datafusion::physical_expr::expressions::Column;

    use crate::join_reorder::dp_plan::PlanType;
    use crate::join_reorder::graph::{JoinEdge, StableColumn};

    let schema = Arc::new(Schema::new(vec![Field::new(
        "col1",
        DataType::Int32,
        false,
    )]));

    let mut graph = QueryGraph::new();
    for i in 0..3 {
        let plan = Arc::new(EmptyExec::new(schema.clone()));
        let relation = RelationNode::new(plan, i, 1000.0, 1000.0, Statistics::new_unknown(&schema));
        graph.add_relation(relation);
    }

    // One edge connecting relations 0 and 1.
    let filter = Arc::new(Column::new("R0.C0", 0)) as Arc<dyn PhysicalExpr>;
    graph.add_edge(JoinEdge::new(
        JoinSet::new_singleton(0)?,
        JoinSet::new_singleton(1)?,
        filter,
        JoinType::Inner,
        vec![(
            StableColumn {
                relation_id: 0,
                column_index: 0,
                name: "col1".to_string(),
            },
            StableColumn {
                relation_id: 1,
                column_index: 0,
                name: "col1".to_string(),
            },
        )],
    ))?;

    // DP table with leaves and a cartesian join.
    let mut dp_table: JoinSetMap<Arc<DPPlan>> = JoinSetMap::default();
    let leaf0 = Arc::new(DPPlan::new_leaf(0, 1000.0)?);
    let leaf1 = Arc::new(DPPlan::new_leaf(1, 1000.0)?);
    let leaf2 = Arc::new(DPPlan::new_leaf(2, 1000.0)?);
    dp_table.insert(leaf0.join_set, Arc::clone(&leaf0));
    dp_table.insert(leaf1.join_set, Arc::clone(&leaf1));
    dp_table.insert(leaf2.join_set, Arc::clone(&leaf2));

    // First join (0,1) with the single edge at index 0.
    let join01 = Arc::new(DPPlan {
        join_set: JoinSet::from_iter([0usize, 1usize])?,
        plan_type: PlanType::Join {
            left_set: leaf0.join_set,
            right_set: leaf1.join_set,
            edge_indices: vec![0],
        },
        cost: 0.0,
        cardinality: 1000.0,
        width: 2.0,
        streams: vec![],
        mode: None,
        statistics: None,
    });
    dp_table.insert(join01.join_set, Arc::clone(&join01));

    // Then cartesian join between (0,1) and 2 (no connecting edges).
    let join012 = Arc::new(DPPlan {
        join_set: JoinSet::from_iter([0usize, 1usize, 2usize])?,
        plan_type: PlanType::Join {
            left_set: join01.join_set,
            right_set: leaf2.join_set,
            edge_indices: vec![],
        },
        cost: 0.0,
        cardinality: 1_000_000.0,
        width: 3.0,
        streams: vec![],
        mode: None,
        statistics: None,
    });
    dp_table.insert(join012.join_set, Arc::clone(&join012));

    let mut reconstructor = PlanReconstructor::new(&dp_table, &graph);
    let (plan, _map) = reconstructor.reconstruct(&join012)?;
    assert_eq!(plan.name(), "CrossJoinExec");
    Ok(())
}

#[test]
fn test_reconstruct_theta_join_uses_nested_loop_join_exec() -> Result<()> {
    // Build a graph with 2 relations and a join edge that has *no equi_pairs* but does have
    // a join predicate (theta join). Reconstructor should materialize NestedLoopJoinExec.

    use datafusion::logical_expr::{JoinType, Operator};
    use datafusion::physical_expr::expressions::{BinaryExpr, Column};

    use crate::join_reorder::dp_plan::PlanType;
    use crate::join_reorder::graph::JoinEdge;

    let schema = Arc::new(Schema::new(vec![Field::new(
        "col1",
        DataType::Int32,
        false,
    )]));

    let mut graph = QueryGraph::new();
    for i in 0..2 {
        let plan = Arc::new(EmptyExec::new(schema.clone()));
        let relation = RelationNode::new(plan, i, 1000.0, 1000.0, Statistics::new_unknown(&schema));
        graph.add_relation(relation);
    }

    // Join predicate: R0.C0 < R1.C0 (no equi_pairs recorded).
    let filter = Arc::new(BinaryExpr::new(
        Arc::new(Column::new("R0.C0", 0)),
        Operator::Lt,
        Arc::new(Column::new("R1.C0", 0)),
    )) as Arc<dyn PhysicalExpr>;
    // Use a non-inner join type to ensure we support theta join beyond inner joins.
    graph.add_edge(JoinEdge::new(
        JoinSet::new_singleton(0)?,
        JoinSet::new_singleton(1)?,
        filter,
        JoinType::Left,
        vec![],
    ))?;

    // DP table with leaves and the join using the single edge at index 0.
    let mut dp_table: JoinSetMap<Arc<DPPlan>> = JoinSetMap::default();
    let leaf0 = Arc::new(DPPlan::new_leaf(0, 1000.0)?);
    let leaf1 = Arc::new(DPPlan::new_leaf(1, 1000.0)?);
    dp_table.insert(leaf0.join_set, Arc::clone(&leaf0));
    dp_table.insert(leaf1.join_set, Arc::clone(&leaf1));

    let join01 = Arc::new(DPPlan {
        join_set: JoinSet::from_iter([0usize, 1usize])?,
        plan_type: PlanType::Join {
            left_set: leaf0.join_set,
            right_set: leaf1.join_set,
            edge_indices: vec![0],
        },
        cost: 0.0,
        cardinality: 1000.0,
        width: 2.0,
        streams: vec![],
        mode: None,
        statistics: None,
    });
    dp_table.insert(join01.join_set, Arc::clone(&join01));

    let mut reconstructor = PlanReconstructor::new(&dp_table, &graph);
    let (plan, _map) = reconstructor.reconstruct(&join01)?;
    assert_eq!(plan.name(), "NestedLoopJoinExec");
    Ok(())
}
