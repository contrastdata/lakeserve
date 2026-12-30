use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::common::NullEquality;
use datafusion::logical_expr::{JoinType, Operator};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{BinaryExpr, Column, Literal};
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy};
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::scalar::ScalarValue;

use super::*;

fn find_node_by_name(plan: Arc<dyn ExecutionPlan>, name: &str) -> Option<Arc<dyn ExecutionPlan>> {
    if plan.name() == name {
        return Some(plan);
    }
    for child in plan.children() {
        if let Some(found) = find_node_by_name(Arc::clone(child), name) {
            return Some(found);
        }
    }
    None
}

/// The recursive optimizer processes a plan whose root is a boundary node and preserves its
/// structure.
#[test]
fn test_recursive_optimizer_with_boundaries() -> Result<()> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("name", DataType::Utf8, false),
    ]));
    let table = Arc::new(EmptyExec::new(schema.clone()));

    // Create an AggregateExec on top (this is a boundary node)
    let group_by = PhysicalGroupBy::new_single(vec![(
        Arc::new(Column::new("id", 0)) as Arc<dyn datafusion::physical_expr::PhysicalExpr>,
        "id".to_string(),
    )]);

    let aggregate = Arc::new(AggregateExec::try_new(
        AggregateMode::Partial,
        group_by,
        vec![],
        vec![],
        table,
        schema,
    )?);

    let join_reorder = JoinReorder::default();
    let optimized_plan = join_reorder.find_and_optimize_regions(
        aggregate.clone(),
        &join_reorder.options,
        &SessionStatistics::default(),
    )?;

    // Should complete without errors and preserve the structure
    assert_eq!(optimized_plan.name(), "AggregateExec");
    assert_eq!(optimized_plan.children().len(), 1);
    assert_eq!(optimized_plan.children()[0].name(), "EmptyExec");

    Ok(())
}

/// Root -> Aggregate -> Join -> Tables: the recursive optimizer optimizes the join under the
/// aggregate.
#[test]
fn test_recursive_boundary_handling_with_aggregate() -> Result<()> {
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
    let left_col1 =
        Arc::new(Column::new("id", 0)) as Arc<dyn datafusion::physical_expr::PhysicalExpr>;
    let right_col1 =
        Arc::new(Column::new("id", 0)) as Arc<dyn datafusion::physical_expr::PhysicalExpr>;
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
        false,
    )?);

    // Create second join: (table1 ⋈ table2) ⋈ table3
    let left_col2 =
        Arc::new(Column::new("id", 0)) as Arc<dyn datafusion::physical_expr::PhysicalExpr>;
    let right_col2 =
        Arc::new(Column::new("id", 0)) as Arc<dyn datafusion::physical_expr::PhysicalExpr>;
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
        false,
    )?);

    // Create an AggregateExec on top of the joins
    // This simulates a boundary that should NOT prevent optimization of joins below
    let group_by = PhysicalGroupBy::new_single(vec![(
        Arc::new(Column::new("name", 1)) as Arc<dyn datafusion::physical_expr::PhysicalExpr>,
        "name".to_string(),
    )]);

    let join2_schema = join2.schema();
    let aggregate = Arc::new(AggregateExec::try_new(
        AggregateMode::Partial,
        group_by,
        vec![], // No aggregate expressions for simplicity
        vec![], // No filter expressions
        join2,
        join2_schema,
    )?);

    // Create a simple projection on top to simulate a complete query plan
    let projection_exprs = vec![(
        Arc::new(Column::new("name", 0)) as Arc<dyn datafusion::physical_expr::PhysicalExpr>,
        "name".to_string(),
    )];
    let root_plan = Arc::new(ProjectionExec::try_new(projection_exprs, aggregate)?);

    let join_reorder = JoinReorder::default();
    let optimized_plan = join_reorder.find_and_optimize_regions(
        root_plan.clone(),
        &join_reorder.options,
        &SessionStatistics::default(),
    )?;

    // The optimized plan should have the same structure at the top level
    // (ProjectionExec -> AggregateExec), with joins underneath optimized
    assert_eq!(optimized_plan.name(), "ProjectionExec");
    assert_eq!(optimized_plan.children().len(), 1);

    let aggregate_child = &optimized_plan.children()[0];
    assert_eq!(aggregate_child.name(), "AggregateExec");

    // The joins under the aggregate are processed and the plan structure is preserved.
    assert!(!aggregate_child.children().is_empty());

    Ok(())
}

/// Nested boundaries: Root -> Aggregate1 -> Join1 -> Aggregate2 -> Join2 -> Tables.
#[test]
fn test_nested_boundary_handling() -> Result<()> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("value", DataType::Int32, false),
    ]));

    let table1 = Arc::new(EmptyExec::new(schema.clone()));
    let table2 = Arc::new(EmptyExec::new(schema.clone()));
    let table3 = Arc::new(EmptyExec::new(schema.clone()));
    let table4 = Arc::new(EmptyExec::new(schema.clone()));

    // Create lower join: table3 ⋈ table4
    let on_conditions = vec![(
        Arc::new(Column::new("id", 0)) as Arc<dyn datafusion::physical_expr::PhysicalExpr>,
        Arc::new(Column::new("id", 0)) as Arc<dyn datafusion::physical_expr::PhysicalExpr>,
    )];

    let lower_join = Arc::new(HashJoinExec::try_new(
        table3,
        table4,
        on_conditions.clone(),
        None,
        &JoinType::Inner,
        None,
        PartitionMode::Auto,
        NullEquality::NullEqualsNothing,
        false,
    )?);

    // Create lower aggregate
    let group_by = PhysicalGroupBy::new_single(vec![(
        Arc::new(Column::new("id", 0)) as Arc<dyn datafusion::physical_expr::PhysicalExpr>,
        "id".to_string(),
    )]);

    let lower_join_schema = lower_join.schema();
    let lower_aggregate = Arc::new(AggregateExec::try_new(
        AggregateMode::Partial,
        group_by.clone(),
        vec![],
        vec![],
        lower_join,
        lower_join_schema,
    )?);

    // Create upper join: table1 ⋈ table2 ⋈ lower_aggregate
    let upper_join1 = Arc::new(HashJoinExec::try_new(
        table1,
        table2,
        on_conditions.clone(),
        None,
        &JoinType::Inner,
        None,
        PartitionMode::Auto,
        NullEquality::NullEqualsNothing,
        false,
    )?);

    let upper_join2 = Arc::new(HashJoinExec::try_new(
        upper_join1,
        lower_aggregate,
        on_conditions,
        None,
        &JoinType::Inner,
        None,
        PartitionMode::Auto,
        NullEquality::NullEqualsNothing,
        false,
    )?);

    // Create upper aggregate
    let upper_join2_schema = upper_join2.schema();
    let upper_aggregate = Arc::new(AggregateExec::try_new(
        AggregateMode::Final,
        group_by,
        vec![],
        vec![],
        upper_join2,
        upper_join2_schema,
    )?);

    let join_reorder = JoinReorder::default();
    let optimized_plan = join_reorder.find_and_optimize_regions(
        upper_aggregate.clone(),
        &join_reorder.options,
        &SessionStatistics::default(),
    )?;

    // Should complete without errors and preserve the aggregate boundaries
    assert_eq!(optimized_plan.name(), "AggregateExec");
    assert!(!optimized_plan.children().is_empty());

    Ok(())
}

/// Regression test: nested reorderable regions inside leaf nodes of a higher-level region
/// must still be optimized. This requires a bottom-up traversal.
#[test]
fn test_nested_reorderable_region_under_leaf_is_optimized() -> Result<()> {
    // Tables use the same simple schema so join conditions can consistently reference `id`.
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));

    let t1 = Arc::new(EmptyExec::new(schema.clone()));
    let t2 = Arc::new(EmptyExec::new(schema.clone()));
    let t3 = Arc::new(EmptyExec::new(schema.clone()));
    let t4 = Arc::new(EmptyExec::new(schema.clone()));
    let t5 = Arc::new(EmptyExec::new(schema.clone()));

    let on = vec![(
        Arc::new(Column::new("id", 0)) as Arc<dyn PhysicalExpr>,
        Arc::new(Column::new("id", 0)) as Arc<dyn PhysicalExpr>,
    )];

    // Build a nested reorderable region (3 relations): (t1 ⋈ t2) ⋈ t3
    let join12 = Arc::new(HashJoinExec::try_new(
        t1,
        t2,
        on.clone(),
        None,
        &JoinType::Inner,
        None,
        PartitionMode::Auto,
        NullEquality::NullEqualsNothing,
        false, // null_aware
    )?);
    let join123 = Arc::new(HashJoinExec::try_new(
        join12,
        t3,
        on.clone(),
        None,
        &JoinType::Inner,
        None,
        PartitionMode::Auto,
        NullEquality::NullEqualsNothing,
        false, // null_aware
    )?);

    // Wrap the nested joins in a boundary node that GraphBuilder treats as a leaf.
    // FilterExec is such a boundary: it has a child but graph building does not see through
    // it.
    let pred: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
        Arc::new(Column::new("id", 0)),
        Operator::Gt,
        Arc::new(Literal::new(ScalarValue::Int32(Some(0)))),
    ));
    let filtered_subplan = Arc::new(FilterExec::try_new(pred, join123)?);

    // Higher-level reorderable region (3 relations): (filtered_subplan ⋈ t4) ⋈ t5
    let join4 = Arc::new(HashJoinExec::try_new(
        filtered_subplan,
        t4,
        on.clone(),
        None,
        &JoinType::Inner,
        None,
        PartitionMode::Auto,
        NullEquality::NullEqualsNothing,
        false, // null_aware
    )?);
    let root = Arc::new(HashJoinExec::try_new(
        join4,
        t5,
        on,
        None,
        &JoinType::Inner,
        None,
        PartitionMode::Auto,
        NullEquality::NullEqualsNothing,
        false, // null_aware
    )?);

    let join_reorder = JoinReorder::default();
    let optimized_plan = join_reorder.find_and_optimize_regions(
        root,
        &join_reorder.options,
        &SessionStatistics::default(),
    )?;

    // Root region should be optimized (>= 3 relations), producing a ProjectionExec.
    assert_eq!(optimized_plan.name(), "ProjectionExec");

    // The nested region under FilterExec must also be optimized, producing its own
    // ProjectionExec.
    #[expect(clippy::expect_used)]
    let filter_node = find_node_by_name(optimized_plan, "FilterExec")
        .expect("expected FilterExec leaf to remain in the optimized plan");
    assert_eq!(filter_node.children().len(), 1);
    assert_eq!(filter_node.children()[0].name(), "ProjectionExec");

    Ok(())
}

/// Expressions in projections that reference columns from different tables are rewritten when
/// the join order changes.
#[test]
fn test_reorder_with_complex_projection() -> Result<()> {
    // 1. Setup: Create three tables with different schemas
    let schema_a = Arc::new(Schema::new(vec![
        Field::new("a_id", DataType::Int32, false),
        Field::new("a_value", DataType::Int32, false),
    ]));
    let schema_b = Arc::new(Schema::new(vec![
        Field::new("b_id", DataType::Int32, false),
        Field::new("b_value", DataType::Int32, false),
    ]));
    let schema_c = Arc::new(Schema::new(vec![
        Field::new("c_id", DataType::Int32, false),
        Field::new("c_name", DataType::Utf8, false),
    ]));

    let table_a = Arc::new(EmptyExec::new(schema_a.clone()));
    let table_b = Arc::new(EmptyExec::new(schema_b.clone()));
    let table_c = Arc::new(EmptyExec::new(schema_c.clone()));

    // 2. Build initial join plan: (A JOIN B) JOIN C
    let join_ab_on = vec![(
        Arc::new(Column::new("a_id", 0)) as Arc<dyn PhysicalExpr>,
        Arc::new(Column::new("b_id", 0)) as Arc<dyn PhysicalExpr>,
    )];

    let join_ab = Arc::new(HashJoinExec::try_new(
        table_a,
        table_b,
        join_ab_on,
        None,
        &JoinType::Inner,
        None,
        PartitionMode::Auto,
        NullEquality::NullEqualsNothing,
        false,
    )?);

    let join_abc_on = vec![(
        Arc::new(Column::new("a_id", 0)) as Arc<dyn PhysicalExpr>,
        Arc::new(Column::new("c_id", 0)) as Arc<dyn PhysicalExpr>,
    )];

    let join_abc = Arc::new(HashJoinExec::try_new(
        join_ab,
        table_c,
        join_abc_on,
        None,
        &JoinType::Inner,
        None,
        PartitionMode::Auto,
        NullEquality::NullEqualsNothing,
        false,
    )?);

    // 3. Create a ProjectionExec on top with a complex expression
    // The expression should reference columns from different original tables
    // E.g., SELECT a.a_value + b.b_value, c.c_name FROM ...
    // In the join output schema: [a_id, a_value, b_id, b_value, c_id, c_name]
    // So a_value is at index 1, b_value is at index 3, c_name is at index 5
    let expr_a_value = Arc::new(Column::new("a_value", 1)) as Arc<dyn PhysicalExpr>;
    let expr_b_value = Arc::new(Column::new("b_value", 3)) as Arc<dyn PhysicalExpr>;
    let complex_expr = Arc::new(BinaryExpr::new(expr_a_value, Operator::Plus, expr_b_value))
        as Arc<dyn PhysicalExpr>;

    let proj_exprs = vec![
        (complex_expr, "sum_val".to_string()),
        (
            Arc::new(Column::new("c_name", 5)) as Arc<dyn PhysicalExpr>,
            "c_name".to_string(),
        ),
    ];
    let original_plan = Arc::new(ProjectionExec::try_new(proj_exprs, join_abc)?);

    // 4. Run the optimizer
    let optimizer = JoinReorder::default();
    let optimized_plan = optimizer.find_and_optimize_regions(
        original_plan.clone(),
        &optimizer.options,
        &SessionStatistics::default(),
    )?;

    // 5. Assertions
    assert_eq!(optimized_plan.name(), "ProjectionExec");

    // The schema of the final ProjectionExec must match the original plan's schema exactly
    assert_eq!(original_plan.schema(), optimized_plan.schema());

    assert_eq!(optimized_plan.schema().fields().len(), 2);
    assert_eq!(optimized_plan.schema().field(0).name(), "sum_val");
    assert_eq!(optimized_plan.schema().field(1).name(), "c_name");

    Ok(())
}

#[test]
fn test_build_final_projection_rewrites_nested_derived_expressions() -> Result<()> {
    // An inner projection defines `new_uid_val = uid + inc`, and an outer projection uses it
    // again: `result = new_uid_val + extra`. Rewriting it must not fail with "Rewriting
    // nested complex expressions is not supported".

    let join_output_schema = Arc::new(Schema::new(vec![
        Field::new("uid", DataType::Int32, false),
        Field::new("inc", DataType::Int32, false),
        Field::new("extra", DataType::Int32, false),
    ]));
    let input_plan: Arc<dyn datafusion::physical_plan::ExecutionPlan> =
        Arc::new(EmptyExec::new(join_output_schema));

    // Final join output columns map to stable ids.
    let final_map: ColumnMap = vec![
        ColumnMapEntry::Stable {
            relation_id: 0,
            column_index: 0,
        }, // uid
        ColumnMapEntry::Stable {
            relation_id: 1,
            column_index: 0,
        }, // inc
        ColumnMapEntry::Stable {
            relation_id: 2,
            column_index: 0,
        }, // extra
    ];

    // Nested derived expression: uid + inc (refers to nested_input_map indices 0 and 1).
    let nested_input_map: ColumnMap = vec![
        ColumnMapEntry::Stable {
            relation_id: 0,
            column_index: 0,
        },
        ColumnMapEntry::Stable {
            relation_id: 1,
            column_index: 0,
        },
    ];
    let nested_expr: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
        Arc::new(Column::new("uid", 0)),
        Operator::Plus,
        Arc::new(Column::new("inc", 1)),
    ));

    // Outer projection input schema has 2 cols: [new_uid_val, extra].
    // new_uid_val is Expression (nested), extra is Stable.
    let outer_input_map: ColumnMap = vec![
        ColumnMapEntry::Expression {
            expr: Arc::clone(&nested_expr),
            input_map: nested_input_map,
        },
        ColumnMapEntry::Stable {
            relation_id: 2,
            column_index: 0,
        },
    ];

    // Outer expression: new_uid_val + extra (refers to outer_input_map indices 0 and 1).
    let outer_expr: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
        Arc::new(Column::new("new_uid_val", 0)),
        Operator::Plus,
        Arc::new(Column::new("extra", 1)),
    ));

    let target_map: ColumnMap = vec![ColumnMapEntry::Expression {
        expr: outer_expr,
        input_map: outer_input_map,
    }];

    let join_reorder = JoinReorder::default();
    let plan = join_reorder.build_final_projection(
        Arc::clone(&input_plan),
        &final_map,
        &target_map,
        &["result".to_string()],
    )?;
    #[expect(clippy::expect_used)]
    let proj = plan
        .downcast_ref::<ProjectionExec>()
        .expect("expected ProjectionExec");
    assert_eq!(proj.schema().fields().len(), 1);
    assert_eq!(proj.schema().field(0).name(), "result");

    let cols = collect_columns(&proj.expr()[0].expr);
    let mut indices: Vec<usize> = cols.iter().map(|c| c.index()).collect();
    indices.sort_unstable();
    indices.dedup();
    assert_eq!(indices, vec![0, 1, 2]);

    Ok(())
}

// The tests below use `datafusion::physical_plan::test::exec::StatisticsExec` as leaves so
// the cardinality estimator sees realistic row counts. The resulting plan tree is collapsed
// into a compact shape string (e.g. `HJ(HJ(R0,R1),R2)`), which omits partition modes,
// projection details and on-clause printing, so it is more stable across DataFusion versions
// than `displayable().indent()` while still pinning the build/probe topology and which
// relation ends up where.
//
// Each test also inspects the per-region outcome trace from
// `JoinReorder::take_recorded_outcomes()`, to catch a plan of the same shape whose optimizer
// fell back to greedy (or vice versa).

use datafusion::common::Statistics;
use datafusion::common::stats::Precision;
use datafusion::physical_plan::test::exec::StatisticsExec;

/// Build a `StatisticsExec` leaf with a fixed (id, val) schema, a known total row count,
/// and a known distinct count on the join key. Column names are suffixed with `tag` so
/// every relation has unique column names, mirroring how SQL views show up in practice.
fn stats_leaf(tag: &str, rows: usize, distinct: usize) -> Arc<dyn ExecutionPlan> {
    let id = format!("{tag}_id");
    let val = format!("{tag}_val");
    let schema = Schema::new(vec![
        Field::new(&id, DataType::Int32, false),
        Field::new(&val, DataType::Int32, false),
    ]);
    let mut stats = Statistics::new_unknown(&schema);
    stats.num_rows = Precision::Exact(rows);
    stats.column_statistics[0].distinct_count = Precision::Exact(distinct);
    stats.column_statistics[1].distinct_count = Precision::Exact(distinct);
    Arc::new(StatisticsExec::new(stats, schema))
}

fn hash_inner_join(
    left: Arc<dyn ExecutionPlan>,
    right: Arc<dyn ExecutionPlan>,
    left_key: &str,
    right_key: &str,
) -> Result<Arc<dyn ExecutionPlan>> {
    let left_idx = left
        .schema()
        .index_of(left_key)
        .map_err(|e| DataFusionError::Internal(e.to_string()))?;
    let right_idx = right
        .schema()
        .index_of(right_key)
        .map_err(|e| DataFusionError::Internal(e.to_string()))?;
    let on: Vec<(Arc<dyn PhysicalExpr>, Arc<dyn PhysicalExpr>)> = vec![(
        Arc::new(Column::new(left_key, left_idx)),
        Arc::new(Column::new(right_key, right_idx)),
    )];
    Ok(Arc::new(HashJoinExec::try_new(
        left,
        right,
        on,
        None,
        &JoinType::Inner,
        None,
        PartitionMode::Auto,
        NullEquality::NullEqualsNothing,
        false,
    )?))
}

/// Collapse a plan tree into a compact shape string. Inner HashJoinExec becomes `HJ(L,R)`
/// where L and R are recursively rendered. Any other node that has children is rendered
/// as `<Name>(child0,child1,...)`. Leaves are rendered by their declared op name (e.g.
/// `StatisticsExec`) tagged with a stable identifier derived from the FIRST column name
/// in their output schema, so the renaming convention from `stats_leaf` (e.g. `a_id` ->
/// `R[a]`) makes the position of each input relation in the final tree directly readable.
fn shape(plan: &Arc<dyn ExecutionPlan>) -> String {
    let children = plan.children();
    if children.is_empty() {
        let first = plan
            .schema()
            .field(0)
            .name()
            .split('_')
            .next()
            .unwrap_or("?")
            .to_string();
        return format!("R[{first}]");
    }
    let kind = match plan.name() {
        "HashJoinExec" => "HJ".to_string(),
        other => other.to_string(),
    };
    let rendered: Vec<String> = children.iter().map(|c| shape(c)).collect();
    format!("{kind}({})", rendered.join(","))
}

/// Star schema: one big fact joined to three small dimensions on the fact's id column.
/// The cost model must pick a shape that minimises intermediate cardinality. With these
/// stats we lock the *invariants* of the final plan rather than a single concrete shape:
/// (1) the rule completes without fallback, (2) all four relations are present, (3) the
/// tree contains exactly three HashJoinExec nodes, and (4) DP was the terminal path.
#[test]
fn test_plan_shape_star_schema_dp_completes_and_is_locked() -> Result<()> {
    // fact: 1_000_000 rows on f_id (distinct 1_000_000)
    // dim_s: 10 rows; dim_m: 100 rows; dim_l: 10_000 rows.
    let fact = stats_leaf("f", 1_000_000, 1_000_000);
    let dim_s = stats_leaf("s", 10, 10);
    let dim_m = stats_leaf("m", 100, 100);
    let dim_l = stats_leaf("l", 10_000, 10_000);

    // Initial left-deep shape: ((fact ⋈ dim_s) ⋈ dim_m) ⋈ dim_l, all on *_id == f_id.
    let j1 = hash_inner_join(fact, dim_s, "f_id", "s_id")?;
    let j2 = hash_inner_join(j1, dim_m, "f_id", "m_id")?;
    let root = hash_inner_join(j2, dim_l, "f_id", "l_id")?;

    let reorder = JoinReorder::default();
    let optimized =
        reorder.find_and_optimize_regions(root, &reorder.options, &SessionStatistics::default())?;

    // The optimizer must wrap the reordered join tree in a ProjectionExec that pins the
    // original output column order. This is itself an invariant we want locked.
    assert_eq!(optimized.name(), "ProjectionExec");
    assert_eq!(optimized.children().len(), 1);

    let join_tree = Arc::clone(optimized.children()[0]);
    let shape_str = shape(&join_tree);

    // Three inner HashJoinExec nodes => 4 leaves total.
    let hj_count = shape_str.matches("HJ(").count();
    assert_eq!(
        hj_count, 3,
        "expected 3 HashJoinExec nodes, got shape {shape_str}"
    );

    // All four input relations must appear exactly once.
    for tag in ["f", "s", "m", "l"] {
        let needle = format!("R[{tag}]");
        assert_eq!(
            shape_str.matches(&needle).count(),
            1,
            "relation {tag} must appear exactly once in {shape_str}"
        );
    }

    // The outcome trace must contain at least one DP-completion covering all 4 relations.
    // Bottom-up recursion may legitimately enumerate the same join region more than once
    // (an inner sub-region first, then the outer level after the inner is rebuilt), so the
    // test does not pin the number of outcomes, only that the largest-relation enumeration
    // succeeded via DP, never via a greedy fallback.
    let outcomes = reorder.take_recorded_outcomes();
    assert!(
        !outcomes.is_empty(),
        "expected at least one recorded region"
    );
    let max_outcome = outcomes
        .iter()
        .max_by_key(|o| o.relation_count)
        .ok_or_else(|| DataFusionError::Internal("no outcomes recorded".into()))?;
    assert_eq!(max_outcome.relation_count, 4);
    assert_eq!(max_outcome.path, RegionOutcomePath::DpCompleted);
    assert!(
        max_outcome.emit_count > 0,
        "DP path must emit at least one CSG-CMP pair"
    );
    assert!(
        outcomes
            .iter()
            .all(|o| !matches!(o.path, RegionOutcomePath::GreedyFallbackEmitThreshold)),
        "no region should have triggered greedy fallback under default budget, got {outcomes:?}"
    );

    Ok(())
}

/// Same 4-way star, but with the emit budget squeezed to 1 so DP cannot complete. The
/// rule must transparently fall back to greedy and still produce a valid 4-relation
/// tree (one ProjectionExec + three HashJoinExec). The recorded outcome trace must
/// contain at least one greedy-fallback path.
#[test]
fn test_plan_shape_greedy_fallback_when_emit_threshold_exceeded() -> Result<()> {
    let fact = stats_leaf("f", 1_000_000, 1_000_000);
    let dim_s = stats_leaf("s", 10, 10);
    let dim_m = stats_leaf("m", 100, 100);
    let dim_l = stats_leaf("l", 10_000, 10_000);
    let j1 = hash_inner_join(fact, dim_s, "f_id", "s_id")?;
    let j2 = hash_inner_join(j1, dim_m, "f_id", "m_id")?;
    let root = hash_inner_join(j2, dim_l, "f_id", "l_id")?;

    let opts = JoinReorderOptions {
        emit_threshold: 1,
        ..JoinReorderOptions::default()
    };
    let reorder = JoinReorder::new(opts);
    let optimized =
        reorder.find_and_optimize_regions(root, &reorder.options, &SessionStatistics::default())?;

    assert_eq!(optimized.name(), "ProjectionExec");
    let join_tree = Arc::clone(optimized.children()[0]);
    let shape_str = shape(&join_tree);
    assert_eq!(
        shape_str.matches("HJ(").count(),
        3,
        "greedy fallback must still produce a 3-join tree, got {shape_str}"
    );
    for tag in ["f", "s", "m", "l"] {
        let needle = format!("R[{tag}]");
        assert_eq!(
            shape_str.matches(&needle).count(),
            1,
            "relation {tag} must appear exactly once in {shape_str}"
        );
    }

    // At least one of the recorded outcomes must indicate the emit-threshold fallback.
    let outcomes = reorder.take_recorded_outcomes();
    assert!(
        !outcomes.is_empty(),
        "expected at least one recorded region"
    );
    assert!(
        outcomes
            .iter()
            .any(|o| o.path == RegionOutcomePath::GreedyFallbackEmitThreshold),
        "expected at least one greedy-fallback outcome, got {outcomes:?}"
    );

    Ok(())
}

/// Snowflake-ish 5-way chain. We lock that DP completes and that all five inputs land in
/// the final tree with the right number of joins.
#[test]
fn test_plan_shape_snowflake_chain_dp_completes() -> Result<()> {
    let fact = stats_leaf("f", 1_000_000, 1_000_000);
    let d1 = stats_leaf("a", 100, 100);
    let d2 = stats_leaf("b", 500, 500);
    let d3 = stats_leaf("c", 2_000, 2_000);
    let d4 = stats_leaf("d", 50, 50);

    let j1 = hash_inner_join(fact, d1, "f_id", "a_id")?;
    let j2 = hash_inner_join(j1, d2, "f_id", "b_id")?;
    let j3 = hash_inner_join(j2, d3, "f_id", "c_id")?;
    let root = hash_inner_join(j3, d4, "f_id", "d_id")?;

    let reorder = JoinReorder::default();
    let optimized =
        reorder.find_and_optimize_regions(root, &reorder.options, &SessionStatistics::default())?;
    assert_eq!(optimized.name(), "ProjectionExec");
    let join_tree = Arc::clone(optimized.children()[0]);
    let shape_str = shape(&join_tree);

    assert_eq!(
        shape_str.matches("HJ(").count(),
        4,
        "expected 4 HashJoinExec nodes in 5-way join, got {shape_str}"
    );
    for tag in ["f", "a", "b", "c", "d"] {
        let needle = format!("R[{tag}]");
        assert_eq!(
            shape_str.matches(&needle).count(),
            1,
            "relation {tag} must appear exactly once in {shape_str}"
        );
    }

    let outcomes = reorder.take_recorded_outcomes();
    assert!(!outcomes.is_empty());
    let max_outcome = outcomes
        .iter()
        .max_by_key(|o| o.relation_count)
        .ok_or_else(|| DataFusionError::Internal("no outcomes recorded".into()))?;
    assert_eq!(max_outcome.relation_count, 5);
    assert_eq!(max_outcome.path, RegionOutcomePath::DpCompleted);

    Ok(())
}

/// Relations equal on one key join on it once: after two of them join, the third matches
/// either one's key, and the second pair would only repeat the first.
#[test]
fn test_joins_match_an_equivalence_class_once() -> Result<()> {
    let a = stats_leaf("a", 1_000, 1_000);
    let b = stats_leaf("b", 1_000, 1_000);
    let c = stats_leaf("c", 1_000_000, 1_000_000);
    let root = hash_inner_join(hash_inner_join(c, a, "c_id", "a_id")?, b, "c_id", "b_id")?;

    let reorder = JoinReorder::default();
    let optimized =
        reorder.find_and_optimize_regions(root, &reorder.options, &SessionStatistics::default())?;
    let mut joins = vec![];
    let mut plans = vec![optimized];
    while let Some(plan) = plans.pop() {
        if let Some(join) = plan.downcast_ref::<HashJoinExec>() {
            joins.push(join.on().len());
        }
        plans.extend(plan.children().into_iter().cloned());
    }
    assert_eq!(joins, vec![1, 1]);
    Ok(())
}

/// Sanity check on the shape helper: two relations joined directly do *not* enter the
/// reorderable region (< 3 relations), so no outcome is recorded and the plan tree shape
/// is preserved verbatim.
#[test]
fn test_plan_shape_two_relation_join_is_not_reordered() -> Result<()> {
    let a = stats_leaf("a", 100, 100);
    let b = stats_leaf("b", 200, 200);
    let root = hash_inner_join(a, b, "a_id", "b_id")?;

    let reorder = JoinReorder::default();
    let optimized = reorder.find_and_optimize_regions(
        root.clone(),
        &reorder.options,
        &SessionStatistics::default(),
    )?;

    assert_eq!(shape(&optimized), shape(&(root as Arc<dyn ExecutionPlan>)));
    assert!(
        reorder.take_recorded_outcomes().is_empty(),
        "two-relation joins must not be enumerated"
    );
    Ok(())
}

/// Keys of another width than their dimensions' are cast above the joins below them, which must not
/// hide those joins: the order is the one of keys of the same width.
#[test]
fn test_casts_of_keys_do_not_change_the_join_order() -> Result<()> {
    use datafusion::physical_expr::expressions::CastExpr;
    use datafusion::physical_plan::projection::ProjectionExpr;

    let leaf = |tag: &str, columns: &[usize], rows: usize, data_type: &DataType| {
        let fields = (0..columns.len()).map(|i| {
            let name = format!("{tag}_{i}");
            Field::new(name, data_type.clone(), false)
        });
        let schema = Schema::new(fields.collect::<Vec<_>>());
        let mut stats = Statistics::new_unknown(&schema);
        stats.num_rows = Precision::Exact(rows);
        for (column, &distinct) in stats.column_statistics.iter_mut().zip(columns) {
            column.distinct_count = Precision::Exact(distinct);
        }
        Arc::new(StatisticsExec::new(stats, schema)) as Arc<dyn ExecutionPlan>
    };
    let order = |keys: DataType| -> Result<String> {
        // The query is written with the dimension that keeps the fewest rows last.
        let columns = [50, 1_000_000, 100_000, 1000];
        let mut plan = leaf("fact", &columns, 10_000_000, &keys);
        for (tag, key, rows, distinct) in [
            ("large", "fact_1", 1_000_000, 1_000_000),
            ("medium", "fact_2", 50_000, 50_000),
            ("small", "fact_3", 2, 2),
        ] {
            let dimension = leaf(tag, &[distinct, 10], rows, &DataType::Int64);
            let mut key = key.to_string();
            if keys != DataType::Int64 {
                let schema = plan.schema();
                let fields = schema.fields().iter().enumerate();
                let mut exprs = fields
                    .map(|(i, field)| {
                        ProjectionExpr::new(Arc::new(Column::new(field.name(), i)), field.name())
                    })
                    .collect::<Vec<_>>();
                let source = Arc::new(Column::new(&key, schema.index_of(&key)?));
                key = format!("cast_{key}");
                let cast = CastExpr::new(source, DataType::Int64, None);
                exprs.push(ProjectionExpr::new(Arc::new(cast), &key));
                plan = Arc::new(ProjectionExec::try_new(exprs, plan)?);
            }
            plan = hash_inner_join(dimension, plan, &format!("{tag}_0"), &key)?;
        }
        let schema = plan.schema();
        let config = ConfigOptions::default();
        let plan = crate::key_casts::LowerKeyCasts.optimize(plan, &config)?;
        let plan = JoinReorder::default().optimize(plan, &config)?;
        assert_eq!(plan.schema(), schema);
        // Without the projections, which the casts need.
        let mut joins = vec![];
        plan.apply(|node| {
            if node.is::<HashJoinExec>() {
                joins.push(shape(node).replace("ProjectionExec", ""));
            }
            Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
        })?;
        // Parentheses around a projection's input too: the relations' order tells the shape.
        Ok(joins.join(" ").replace(['(', ')'], ""))
    };
    let same = order(DataType::Int64)?;
    assert!(same.contains("R[small]"), "{same}");
    assert_eq!(order(DataType::Int32)?, same);
    Ok(())
}
