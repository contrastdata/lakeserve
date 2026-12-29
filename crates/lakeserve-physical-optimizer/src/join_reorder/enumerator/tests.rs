use std::collections::BTreeSet;
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::common::Statistics;
use datafusion::common::stats::Precision;
use datafusion::logical_expr::{JoinType, Operator};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{BinaryExpr, Column};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::empty::EmptyExec;

use super::*;
use crate::join_reorder::dp_plan::PlanType;
use crate::join_reorder::graph::{JoinEdge, QueryGraph, RelationNode, StableColumn};

fn create_test_graph_with_relations(count: usize) -> QueryGraph {
    let mut graph = QueryGraph::new();
    let schema = Arc::new(Schema::new(vec![Field::new(
        "col1",
        DataType::Int32,
        false,
    )]));

    for i in 0..count {
        let plan = Arc::new(EmptyExec::new(schema.clone()));
        let relation = RelationNode::new(plan, i, 1000.0, 1000.0, Statistics::new_unknown(&schema));
        graph.add_relation(relation);
    }

    graph
}

fn create_star_graph(cardinalities: &[f64], center: usize) -> Result<QueryGraph> {
    let mut graph = QueryGraph::new();
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));

    for (relation_id, &rows) in cardinalities.iter().enumerate() {
        let plan = Arc::new(EmptyExec::new(schema.clone()));
        let relation = RelationNode::new(
            plan,
            relation_id,
            rows,
            rows,
            Statistics::new_unknown(&schema),
        );
        graph.add_relation(relation);
    }

    for relation_id in 0..cardinalities.len() {
        if relation_id == center {
            continue;
        }

        let join_filter = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("id", 0)) as Arc<dyn PhysicalExpr>,
            Operator::Eq,
            Arc::new(Column::new("id", 0)) as Arc<dyn PhysicalExpr>,
        )) as Arc<dyn PhysicalExpr>;

        let edge = JoinEdge::new(
            JoinSet::new_singleton(center)?,
            JoinSet::new_singleton(relation_id)?,
            join_filter,
            JoinType::Inner,
            vec![(
                StableColumn {
                    relation_id: center,
                    column_index: 0,
                    name: format!("R{}.C0", center),
                },
                StableColumn {
                    relation_id,
                    column_index: 0,
                    name: format!("R{}.C0", relation_id),
                },
            )],
        );
        graph.add_edge(edge)?;
    }

    Ok(graph)
}

fn create_graph_with_custom_distinct_stats(
    cardinalities: &[f64],
    distinct_stats: &[Option<usize>],
) -> Result<QueryGraph> {
    assert_eq!(cardinalities.len(), distinct_stats.len());

    let mut graph = QueryGraph::new();
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));

    for (relation_id, &rows) in cardinalities.iter().enumerate() {
        let plan = Arc::new(EmptyExec::new(schema.clone()));
        let mut stats = Statistics::new_unknown(&schema);
        if let Some(distinct) = distinct_stats[relation_id] {
            stats.column_statistics[0].distinct_count = Precision::Exact(distinct);
        }

        let relation = RelationNode::new(plan, relation_id, rows, rows, stats);
        graph.add_relation(relation);
    }

    Ok(graph)
}

fn add_equi_join_edge(graph: &mut QueryGraph, left: usize, right: usize) -> Result<usize> {
    let join_filter = Arc::new(BinaryExpr::new(
        Arc::new(Column::new("id", 0)) as Arc<dyn PhysicalExpr>,
        Operator::Eq,
        Arc::new(Column::new("id", 0)) as Arc<dyn PhysicalExpr>,
    )) as Arc<dyn PhysicalExpr>;

    let edge = JoinEdge::new(
        JoinSet::new_singleton(left)?,
        JoinSet::new_singleton(right)?,
        join_filter,
        JoinType::Inner,
        vec![(
            StableColumn {
                relation_id: left,
                column_index: 0,
                name: format!("R{}.C0", left),
            },
            StableColumn {
                relation_id: right,
                column_index: 0,
                name: format!("R{}.C0", right),
            },
        )],
    );
    let edge_index = graph.edges.len();
    graph.add_edge(edge)?;
    Ok(edge_index)
}

fn normalize_pair(
    left: JoinSet,
    right: JoinSet,
    mut edge_indices: Vec<usize>,
) -> (u64, u64, Vec<usize>) {
    edge_indices.sort_unstable();
    if left.bits() < right.bits() {
        (left.bits(), right.bits(), edge_indices)
    } else {
        (right.bits(), left.bits(), edge_indices)
    }
}

fn is_connected_subset(graph: &QueryGraph, set: JoinSet) -> bool {
    if set.cardinality() <= 1 {
        return true;
    }
    let Some(start) = set.iter().next() else {
        return false;
    };
    let mut visited = JoinSet::new_singleton(start).unwrap();
    loop {
        let mut changed = false;
        for edge in &graph.edges {
            if edge.join_set.is_subset(&set)
                && !edge.join_set.is_disjoint(&visited)
                && !edge.join_set.is_subset(&visited)
            {
                visited |= edge.join_set;
                changed = true;
            }
        }
        if !changed {
            break;
        }
    }
    visited == set
}

fn brute_force_csg_cmp_pairs(graph: &QueryGraph) -> BTreeSet<(u64, u64, Vec<usize>)> {
    let relation_count = graph.relation_count();
    let all_bits = 1u64 << relation_count;
    let mut pairs = BTreeSet::new();

    for left_bits in 1..all_bits {
        for right_bits in 1..all_bits {
            if left_bits & right_bits != 0 || left_bits > right_bits {
                continue;
            }
            let left = JoinSet::from_bits(left_bits);
            let right = JoinSet::from_bits(right_bits);
            if !is_connected_subset(graph, left) || !is_connected_subset(graph, right) {
                continue;
            }

            let edge_indices = graph.get_connecting_edge_indices(left, right);
            if edge_indices.is_empty() || !graph.is_join_pair_legal(left, right, &edge_indices) {
                continue;
            }
            pairs.insert(normalize_pair(left, right, edge_indices));
        }
    }

    pairs
}

fn emitted_pair_set(
    emitted_pairs: &[(JoinSet, JoinSet, Vec<usize>)],
) -> BTreeSet<(u64, u64, Vec<usize>)> {
    emitted_pairs
        .iter()
        .map(|(left, right, edge_indices)| normalize_pair(*left, *right, edge_indices.clone()))
        .collect()
}

/// Asserts that `plan` is linear: each join adds one base relation, as the build or the probe
/// side of the plan of the relations before it. Returns the relations of its first join.
fn assert_linear(plan: &Arc<DPPlan>, dp_table: &JoinSetMap<Arc<DPPlan>>) -> JoinSet {
    let PlanType::Join {
        left_set,
        right_set,
        ..
    } = &plan.plan_type
    else {
        return plan.join_set;
    };
    let (added, before) = if right_set.cardinality() == 1 {
        (right_set, left_set)
    } else {
        (left_set, right_set)
    };
    assert_eq!(
        added.cardinality(),
        1,
        "each greedy step should add exactly one base relation"
    );
    assert!(
        matches!(
            dp_table.get(added).unwrap().plan_type,
            PlanType::Leaf { .. }
        ),
        "the added side must be a leaf in a linear plan"
    );
    if before.cardinality() == 1 {
        return plan.join_set;
    }
    assert_linear(dp_table.get(before).unwrap(), dp_table)
}

#[test]
fn test_plan_enumerator_creation() {
    let graph = create_test_graph_with_relations(2);
    let enumerator = PlanEnumerator::new(graph, JoinReorderOptions::default());
    assert_eq!(enumerator.query_graph.relation_count(), 2);
    assert!(enumerator.dp_table.is_empty());
}

#[test]
fn test_init_leaf_plans() {
    let graph = create_test_graph_with_relations(2);
    let mut enumerator = PlanEnumerator::new(graph, JoinReorderOptions::default());

    match enumerator.init_leaf_plans() {
        Ok(()) => (),
        Err(_) => unreachable!("init_leaf_plans should succeed in test"),
    }

    assert_eq!(enumerator.dp_table.len(), 2);

    let set0 = JoinSet::new_singleton(0).unwrap();
    let set1 = JoinSet::new_singleton(1).unwrap();

    assert!(enumerator.dp_table.contains_key(&set0));
    assert!(enumerator.dp_table.contains_key(&set1));
}

#[test]
fn test_create_all_relations_set() -> Result<()> {
    let graph = create_test_graph_with_relations(3);
    let enumerator = PlanEnumerator::new(graph, JoinReorderOptions::default());

    let all_set = enumerator.create_all_relations_set()?;
    assert_eq!(all_set.bits(), 7); // 111 in binary = 7
    assert_eq!(all_set.cardinality(), 3);
    Ok(())
}

#[test]
fn test_dphyp_emits_exact_csg_cmp_pairs_for_chain_graph() -> Result<()> {
    let mut graph = create_test_graph_with_relations(4);
    add_equi_join_edge(&mut graph, 0, 1)?;
    add_equi_join_edge(&mut graph, 1, 2)?;
    add_equi_join_edge(&mut graph, 2, 3)?;

    let expected = brute_force_csg_cmp_pairs(&graph);
    let mut enumerator = PlanEnumerator::new(graph, JoinReorderOptions::default());
    let result = enumerator.solve_with_status()?;

    assert_eq!(result.status, JoinReorderStatus::DpCompleted);
    assert_eq!(emitted_pair_set(&enumerator.emitted_pairs), expected);
    Ok(())
}

#[test]
fn test_dphyp_emits_missed_complex_hyperedge_with_parent_split() -> Result<()> {
    let mut graph = create_test_graph_with_relations(3);
    let simple_02 = add_equi_join_edge(&mut graph, 0, 2)?;
    let simple_01 = add_equi_join_edge(&mut graph, 0, 1)?;

    let join_filter = Arc::new(BinaryExpr::new(
        Arc::new(Column::new("R0.C0", 0)) as Arc<dyn PhysicalExpr>,
        Operator::Gt,
        Arc::new(Column::new("R1.C0", 0)) as Arc<dyn PhysicalExpr>,
    )) as Arc<dyn PhysicalExpr>;
    let complex_edge = graph.edges.len();
    graph.add_edge(JoinEdge::new(
        JoinSet::from_iter([0, 1])?,
        JoinSet::new_singleton(2)?,
        join_filter,
        JoinType::Inner,
        vec![],
    ))?;

    let csg = JoinSet::from_iter([0, 2])?;
    let cmp = JoinSet::new_singleton(1)?;
    assert_eq!(
        graph.get_connecting_edge_indices(csg, cmp),
        vec![simple_01, complex_edge]
    );

    let mut enumerator = PlanEnumerator::new(graph, JoinReorderOptions::default());
    let result = enumerator.solve_with_status()?;

    assert_eq!(result.status, JoinReorderStatus::DpCompleted);
    assert!(
        enumerator
            .emitted_pairs
            .iter()
            .any(|(left, right, edge_indices)| {
                normalize_pair(*left, *right, edge_indices.clone())
                    == normalize_pair(csg, cmp, vec![simple_01, complex_edge])
            }),
        "complex edge should be attached at the parent split that first contains all dependencies"
    );
    assert!(
        enumerator
            .emitted_pairs
            .iter()
            .any(|(_, _, edge_indices)| edge_indices.contains(&simple_02)),
        "the setup edge should still participate in DP so {{0, 2}} is a connected CSG"
    );
    Ok(())
}

#[test]
fn test_solve_with_status_reports_threshold_fallback_after_allowed_emits() -> Result<()> {
    let mut graph = create_test_graph_with_relations(3);
    add_equi_join_edge(&mut graph, 0, 1)?;
    add_equi_join_edge(&mut graph, 1, 2)?;

    let mut enumerator = PlanEnumerator::new(
        graph,
        JoinReorderOptions {
            emit_threshold: 1,
            ..Default::default()
        },
    );
    let result = enumerator.solve_with_status()?;

    assert_eq!(
        result.status,
        JoinReorderStatus::FallbackRequired(JoinReorderFallbackReason::EmitThresholdExceeded)
    );
    assert_eq!(
        enumerator.emitted_pairs.len(),
        1,
        "threshold is the maximum number of CSG-CMP pairs emitted before fallback"
    );
    assert_eq!(result.emit_count, 2);
    Ok(())
}

#[test]
fn test_dp_records_smaller_inner_join_build_side() -> Result<()> {
    let mut graph = create_test_graph_with_relations(2);
    graph.relations[0].initial_cardinality = 10_000.0;
    graph.relations[0].base_cardinality = 10_000.0;
    graph.relations[1].initial_cardinality = 10.0;
    graph.relations[1].base_cardinality = 10.0;
    add_equi_join_edge(&mut graph, 0, 1)?;

    let mut enumerator = PlanEnumerator::new(graph, JoinReorderOptions::default());
    let plan = enumerator
        .solve()?
        .ok_or_else(|| DataFusionError::Internal("expected two-way join plan".to_string()))?;

    let PlanType::Join {
        left_set,
        right_set,
        ..
    } = &plan.plan_type
    else {
        return Err(DataFusionError::Internal(
            "expected join plan type".to_string(),
        ));
    };

    assert_eq!(*left_set, JoinSet::new_singleton(1)?);
    assert_eq!(*right_set, JoinSet::new_singleton(0)?);
    Ok(())
}

#[test]
fn a_twin_finds_the_join_order_it_would_find_alone() -> Result<()> {
    // The same star with other rows, as the history corrects them for one enumerator.
    let corrected = create_star_graph(&[1_000_000.0, 10.0, 500.0, 20_000.0, 3.0, 70.0], 0)?;
    let estimated = create_star_graph(&[1_000_000.0, 9_000.0, 4.0, 80.0, 60_000.0, 1.0], 0)?;
    let mut alone = PlanEnumerator::new(estimated.clone(), JoinReorderOptions::default());
    let alone_plan = alone
        .solve()?
        .ok_or_else(|| DataFusionError::Internal("expected a plan".to_string()))?;
    let mut enumerator = PlanEnumerator::new(corrected, JoinReorderOptions::default()).with_twin(
        PlanEnumerator::new(estimated, JoinReorderOptions::default()),
    );
    enumerator.solve_with_status()?;
    let twin = enumerator
        .take_twin()
        .ok_or_else(|| DataFusionError::Internal("expected a twin".to_string()))?;
    let twin_plan = twin
        .full_plan()
        .ok_or_else(|| DataFusionError::Internal("expected a twin plan".to_string()))?;
    assert_eq!(twin_plan.cost, alone_plan.cost);
    let mut joins = PlanEnumerator::joins_of(&twin_plan, &twin.dp_table);
    let mut alone_joins = PlanEnumerator::joins_of(&alone_plan, &alone.dp_table);
    joins.sort_by_key(|(set, _)| set.bits());
    alone_joins.sort_by_key(|(set, _)| set.bits());
    assert_eq!(joins, alone_joins);
    Ok(())
}

#[test]
fn test_solve_greedy_generates_linear_plan() -> Result<()> {
    let graph = create_star_graph(&[1_000_000.0, 4_000.0, 3_000.0, 2_000.0, 1_500.0], 0)?;
    let mut enumerator = PlanEnumerator::new(graph, JoinReorderOptions::default());

    let plan = enumerator.solve_greedy()?;
    assert_eq!(plan.join_set.cardinality(), 5);
    assert_linear(&plan, &enumerator.dp_table);

    Ok(())
}

#[test]
fn test_solve_greedy_starts_from_largest_relation() -> Result<()> {
    // The largest relation is a spoke of the star: starting from it, the first join is the one
    // of it and the hub, which no other start leads to.
    let graph = create_star_graph(&[1_000.0, 2_000.0, 50_000.0, 3_000.0], 0)?;
    let mut enumerator = PlanEnumerator::new(graph, JoinReorderOptions::default());

    let plan = enumerator.solve_greedy()?;
    let first = assert_linear(&plan, &enumerator.dp_table);
    assert_eq!(first, JoinSet::from_iter([0, 2])?, "{first:?}");

    Ok(())
}

#[test]
fn test_neighbors_are_not_pruned_when_threshold_would_have_applied() -> Result<()> {
    let graph = create_star_graph(
        &[
            1_000_000.0, // center
            1_000.0,
            900.0,
            800.0,
            700.0,
            600.0,
            500.0,
            400.0,
            300.0,
            200.0,
        ],
        0,
    )?;
    let mut enumerator = PlanEnumerator::new(graph, JoinReorderOptions::default());

    let neighbors = enumerator.neighbors(JoinSet::new_singleton(0)?, JoinSet::new());

    assert_eq!(neighbors.len(), 9);
    assert!(neighbors.iter().all(|neighbor| neighbor.cardinality() == 1));
    Ok(())
}

#[test]
fn test_fact_anchor_penalty_triggers_for_unanchored_low_confidence_join() -> Result<()> {
    let cardinalities = [50_000_000.0, 1_920_800.0, 1_920_800.0, 20_000.0, 10_000.0];
    let distinct_stats = [None, None, None, None, None];
    let mut graph = create_graph_with_custom_distinct_stats(&cardinalities, &distinct_stats)?;

    let edge_01 = add_equi_join_edge(&mut graph, 0, 1)?;
    let _edge_02 = add_equi_join_edge(&mut graph, 0, 2)?;
    let _edge_03 = add_equi_join_edge(&mut graph, 0, 3)?;
    let _edge_04 = add_equi_join_edge(&mut graph, 0, 4)?;
    let edge_12 = add_equi_join_edge(&mut graph, 1, 2)?;

    let enumerator = PlanEnumerator::new(graph, JoinReorderOptions::default());
    assert!(enumerator.enable_fact_anchor_heuristic);

    let dim_parent = JoinSet::from_iter([1, 2])?;
    assert!(enumerator.should_apply_fact_anchor_penalty(dim_parent, &[edge_12]));

    let anchored_parent = JoinSet::from_iter([0, 1])?;
    assert!(!enumerator.should_apply_fact_anchor_penalty(anchored_parent, &[edge_01]));
    Ok(())
}

#[test]
fn test_fact_anchor_penalty_skips_when_one_side_has_distinct_stats() -> Result<()> {
    let cardinalities = [50_000_000.0, 1_920_800.0, 1_920_800.0, 20_000.0, 10_000.0];
    let distinct_stats = [None, Some(1000), None, None, None];
    let mut graph = create_graph_with_custom_distinct_stats(&cardinalities, &distinct_stats)?;

    let _edge_01 = add_equi_join_edge(&mut graph, 0, 1)?;
    let _edge_02 = add_equi_join_edge(&mut graph, 0, 2)?;
    let _edge_03 = add_equi_join_edge(&mut graph, 0, 3)?;
    let _edge_04 = add_equi_join_edge(&mut graph, 0, 4)?;
    let edge_12 = add_equi_join_edge(&mut graph, 1, 2)?;

    let enumerator = PlanEnumerator::new(graph, JoinReorderOptions::default());
    assert!(enumerator.enable_fact_anchor_heuristic);

    let dim_parent = JoinSet::from_iter([1, 2])?;
    assert!(!enumerator.should_apply_fact_anchor_penalty(dim_parent, &[edge_12]));
    Ok(())
}

#[test]
fn test_fact_anchor_heuristic_disabled_when_no_clear_anchor_shape() -> Result<()> {
    let cardinalities = [1_000.0, 950.0, 900.0, 850.0, 800.0];
    let distinct_stats = [None, None, None, None, None];
    let graph = create_graph_with_custom_distinct_stats(&cardinalities, &distinct_stats)?;

    let enumerator = PlanEnumerator::new(graph, JoinReorderOptions::default());
    assert!(!enumerator.enable_fact_anchor_heuristic);
    Ok(())
}

#[test]
fn a_dynamic_filter_keeps_the_probe_rows_its_join_matches() -> Result<()> {
    // Sales on a thousand dates, and ten of the dates.
    let mut graph =
        create_graph_with_custom_distinct_stats(&[1_000_000.0, 10.0], &[Some(1000), Some(10)])?;
    let edge = add_equi_join_edge(&mut graph, 0, 1)?;
    let enumerator = PlanEnumerator::new(graph, JoinReorderOptions::default());
    let sales = DPPlan::new_leaf(0, 1_000_000.0)?;
    let dates = DPPlan::new_leaf(1, 10.0)?;
    let filter = |build: &DPPlan, probe: &DPPlan, cardinality| {
        enumerator
            .probe_filter(build, probe, &[edge], cardinality)
            .ok_or_else(|| DataFusionError::Internal("expected a filter".to_string()))
    };

    // The dates' filter keeps the sales on their dates, and looks up every sale.
    let dated = filter(&dates, &sales, 10_000.0)?;
    assert_eq!((dated.relation, dated.rows), (0, 1_000_000.0));
    assert!((dated.kept - 0.01).abs() < 1e-9);

    // Where the join is estimated to match every sale, the filter is taken to keep them all.
    assert_eq!(filter(&dates, &sales, 1_000_000.0)?.kept, 1.0);

    // The sales filter no dates, as they hold all of them.
    let sold = filter(&sales, &dates, 10_000.0)?;
    assert_eq!((sold.relation, sold.kept, sold.rows), (1, 1.0, 10.0));
    assert_eq!((dated.keys, sold.keys), (1, 1));
    Ok(())
}

#[test]
fn a_dynamic_filter_reads_each_probe_key_column_once() -> Result<()> {
    // Returns that join customers and their demographics on one column of the returns, and
    // the edge between the two that the equalities imply.
    let mut graph = create_graph_with_custom_distinct_stats(
        &[1_000_000.0, 1000.0, 100.0],
        &[Some(1000), Some(1000), Some(100)],
    )?;
    let customers = add_equi_join_edge(&mut graph, 1, 0)?;
    let demographics = add_equi_join_edge(&mut graph, 2, 0)?;
    let implied = add_equi_join_edge(&mut graph, 1, 2)?;
    let enumerator = PlanEnumerator::new(graph, JoinReorderOptions::default());
    let returns = DPPlan::new_leaf(0, 1_000_000.0)?;
    let build = DPPlan::new_join(
        JoinSet::new_singleton(1)?,
        JoinSet::new_singleton(2)?,
        vec![implied],
        0.0,
        100.0,
    );
    let filter = enumerator
        .probe_filter(&build, &returns, &[customers, demographics], 100_000.0)
        .ok_or_else(|| DataFusionError::Internal("expected a filter".to_string()))?;
    assert_eq!((filter.relation, filter.keys), (0, 1));
    Ok(())
}

/// Sales over a year of days in twelve files of 1 MiB, each of the days of one month.
fn monthly_sales() -> Arc<dyn ExecutionPlan> {
    use datafusion::common::ScalarValue;
    use datafusion::datasource::listing::PartitionedFile;
    use datafusion::datasource::physical_plan::{FileGroup, FileScanConfigBuilder, ParquetSource};
    use datafusion::datasource::source::DataSourceExec;
    use datafusion::execution::object_store::ObjectStoreUrl;

    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
    let units = (0..12)
        .map(|month| {
            let mut statistics = Statistics::new_unknown(&schema);
            statistics.num_rows = Precision::Exact(100_000);
            let bounds = &mut statistics.column_statistics[0];
            bounds.min_value = Precision::Exact(ScalarValue::Int32(Some(month * 30)));
            bounds.max_value = Precision::Exact(ScalarValue::Int32(Some(month * 30 + 29)));
            PartitionedFile::new(format!("sales-{month}.parquet"), 1 << 20)
                .with_statistics(Arc::new(statistics))
        })
        .collect();
    let source = Arc::new(ParquetSource::new(Arc::clone(&schema)));
    let config = FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), source)
        .with_file_groups(vec![FileGroup::new(units)])
        .build();
    DataSourceExec::from_data_source(config)
}

/// The sales of [`monthly_sales`] and six days of the second month, joined on the day.
fn sales_of_six_days() -> Result<(QueryGraph, usize)> {
    use datafusion::common::ScalarValue;

    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
    let mut graph = QueryGraph::new();
    let mut sales = Statistics::new_unknown(&schema);
    sales.column_statistics[0].distinct_count = Precision::Exact(360);
    graph.add_relation(RelationNode::new(
        monthly_sales(),
        0,
        1_200_000.0,
        1_200_000.0,
        sales,
    ));
    let mut days = Statistics::new_unknown(&schema);
    let bounds = &mut days.column_statistics[0];
    bounds.distinct_count = Precision::Exact(6);
    bounds.min_value = Precision::Exact(ScalarValue::Int32(Some(35)));
    bounds.max_value = Precision::Exact(ScalarValue::Int32(Some(40)));
    graph.add_relation(RelationNode::new(
        Arc::new(EmptyExec::new(schema)),
        1,
        6.0,
        6.0,
        days,
    ));
    let edge = add_equi_join_edge(&mut graph, 0, 1)?;
    Ok((graph, edge))
}

#[test]
fn a_dynamic_filter_reads_the_files_whose_bounds_meet_its_keys() -> Result<()> {
    let (graph, edge) = sales_of_six_days()?;
    let options = JoinReorderOptions {
        scan_read_weight: 0.1,
        ..JoinReorderOptions::default()
    };
    let enumerator = PlanEnumerator::new(graph.clone(), options);
    let sales = DPPlan::new_leaf(0, 1_200_000.0)?;
    let days_of = |enumerator: &PlanEnumerator| -> Result<DPPlan> {
        Ok(DPPlan::new_leaf(1, 6.0)?.with_statistics(enumerator.cardinality_estimator.leaf(1)))
    };
    let days = days_of(&enumerator)?;
    let filter = |enumerator: &PlanEnumerator, build: &DPPlan, probe: &DPPlan| {
        enumerator
            .probe_filter(build, probe, &[edge], 20_000.0)
            .ok_or_else(|| DataFusionError::Internal("expected a filter".to_string()))
    };

    // The six days lie in one month: the filter leaves one file of twelve to read, of a scan
    // that costs its rows at the weight.
    let dated = filter(&enumerator, &days, &sales)?;
    assert!((dated.read - 1.0 / 12.0).abs() < 1e-9, "{}", dated.read);
    assert!(
        (dated.scan - 1_200_000.0 * 0.1).abs() < 1e-6,
        "{}",
        dated.scan
    );
    // The days' scan has no files to skip.
    assert_eq!(filter(&enumerator, &sales, &days)?.read, 1.0);

    // Unpriced, scans are read in full and cost nothing.
    let unpriced = PlanEnumerator::new(
        graph,
        JoinReorderOptions {
            scan_read_weight: 0.0,
            ..JoinReorderOptions::default()
        },
    );
    let dated = filter(&unpriced, &days_of(&unpriced)?, &sales)?;
    assert_eq!((dated.read, dated.scan), (1.0, 0.0));
    Ok(())
}
