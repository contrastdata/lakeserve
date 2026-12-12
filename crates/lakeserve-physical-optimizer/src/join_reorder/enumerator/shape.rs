//! The mode of each join the enumerator plans, by the rules of [`crate::join_shape`] applied to
//! its estimates: the reorder decides the shape of its joins and costs them in it, and no later
//! rule decides them again, as in Trino, where the join reorder sets the distribution of each join
//! it plans and distribution selection only decides the joins that have none.

use std::collections::HashMap;

use datafusion::common::JoinType;
use datafusion::physical_expr::{Partitioning, split_conjunction};
use datafusion::physical_plan::ExecutionPlanProperties;
use datafusion::physical_plan::joins::PartitionMode;

use crate::join_reorder::JoinReorderOptions;
use crate::join_reorder::cost_model::JoinBuild;
use crate::join_reorder::dp_plan::{DPPlan, PlanType};
use crate::join_reorder::enumerator::PlanEnumerator;
use crate::join_reorder::graph::StableColumn;
use crate::join_shape::{
    CollectThresholds, GroupingSet, InputSize, SharedBuilds, clusters_groups,
    parallel_probe_is_cheaper,
};

/// A column of a relation of the query graph: its relation id and its index in the relation.
type RelationColumn = (usize, usize);

/// What the nearest aggregation above a region groups the region's rows by.
#[derive(Debug, Clone, PartialEq)]
pub struct RegionGrouping {
    /// For each expression the aggregation groups by, the column of a relation whose values it
    /// takes, where the region passes the column on.
    pub columns: Vec<Option<RelationColumn>>,
    /// The distinct values of each expression, where the statistics of the aggregation's input
    /// tell them.
    pub distinct: Vec<Option<usize>>,
    /// The grouping sets: for each, which expressions it leaves out.
    pub sets: Vec<Vec<bool>>,
}

/// The session's rules for collecting a build, as the reorder applies them to its joins.
#[derive(Debug, Clone, Copy)]
pub(super) struct CollectRules {
    thresholds: CollectThresholds,
    /// Whether join selection's exception for a parallel probe applies, as it does in a session
    /// of default thresholds.
    parallel_probe: bool,
    shared: Option<SharedBuilds>,
}

impl CollectRules {
    pub(super) fn of(options: &JoinReorderOptions) -> Self {
        let thresholds = CollectThresholds {
            bytes: options.collect_bytes,
            rows: options.collect_rows,
        };
        Self {
            thresholds,
            parallel_probe: thresholds.are_defaults(),
            shared: SharedBuilds::new(thresholds, options.partitions),
        }
    }
}

impl PlanEnumerator {
    /// The mode of a hash join that builds `build` and probes `probe` by `edge_indices` into
    /// `cardinality` rows: collected where join selection collects the build by the session's
    /// thresholds or for a parallel probe, or where [`SharedBuilds`] shares it and partitioning
    /// clusters no aggregation above; partitioned otherwise.
    pub(super) fn join_build(
        &self,
        build: &DPPlan,
        probe: &DPPlan,
        edge_indices: &[usize],
        cardinality: f64,
    ) -> JoinBuild {
        let rules = self.collect_rules;
        let size = self.input_size(build);
        let collected = size.below(&rules.thresholds)
            || (rules.parallel_probe && self.probes_in_parallel(build, probe, edge_indices, &size))
            || rules.shared.is_some_and(|shared| {
                shared.shares(&size, rows(probe.cardinality))
                    && !self.clusters_groups(build, edge_indices, cardinality, shared)
            });
        // A collected build gathers its rows into one table. The bytes in the statistics
        // can be a compressed file size, even for columns carried through a join below.
        // As in InputSize::table_bytes, charge at least the fixed-width columns in memory.
        // Only compare an actual estimate: a width filled in with the region mean says
        // nothing about compression.
        if collected {
            JoinBuild {
                mode: PartitionMode::CollectLeft,
                min_width: self
                    .row_width
                    .filter(|_| build.join_set.is_subset(&self.known_widths))
                    .map_or(0.0, |mean| size.fixed_width as f64 / mean),
            }
        } else {
            JoinBuild {
                mode: PartitionMode::Partitioned,
                min_width: 0.0,
            }
        }
    }

    /// The size of `plan`'s rows: their bytes by the widths of its relations, as join selection
    /// reads them from the relations' statistics, and their columns of fixed width.
    fn input_size(&self, plan: &DPPlan) -> InputSize {
        let (fixed_width, fixed_only) =
            plan.join_set
                .iter()
                .fold((0, true), |(width, fixed_only), relation| {
                    let (relation_width, relation_fixed) = self
                        .fixed_widths
                        .get(relation)
                        .copied()
                        .unwrap_or((0, false));
                    (width + relation_width, fixed_only && relation_fixed)
                });
        InputSize {
            rows: Some(rows(plan.cardinality)),
            bytes: self
                .row_width
                .map(|row_width| rows(plan.cardinality * plan.width * row_width)),
            fixed_width,
            fixed_only,
        }
    }

    /// Whether join selection's exception for a parallel probe collects `build`, of `size`: a
    /// join on one key without another condition, whose probe no partitioned join hashes.
    fn probes_in_parallel(
        &self,
        build: &DPPlan,
        probe: &DPPlan,
        edge_indices: &[usize],
        size: &InputSize,
    ) -> bool {
        let [index] = edge_indices else {
            return false;
        };
        let Some(edge) = self.query_graph.edges.get(*index) else {
            return false;
        };
        let [(a, b)] = edge.equi_pairs.as_slice() else {
            return false;
        };
        if edge.join_type != JoinType::Inner || split_conjunction(&edge.filter).len() != 1 {
            return false;
        }
        let key = if build.join_set.contains(a.relation_id) {
            a
        } else {
            b
        };
        // The distinct values of the build's key, as join selection reads them of the build.
        let Some(keys) = build.output_statistics().distinct(key) else {
            return false;
        };
        let hashed = match &probe.plan_type {
            PlanType::Leaf { relation_id } => self
                .query_graph
                .get_relation(*relation_id)
                .is_some_and(|relation| {
                    matches!(relation.plan.output_partitioning(), Partitioning::Hash(..))
                }),
            PlanType::Join { .. } => probe.mode == Some(PartitionMode::Partitioned),
        };
        let partitions = self.options.partitions;
        !hashed
            && parallel_probe_is_cheaper(
                size,
                rows(keys.min(build.cardinality)),
                rows(probe.cardinality),
                partitions,
                partitions,
            )
    }

    /// Whether partitioning a join of `build` by `edge_indices` into `cardinality` rows clusters
    /// the groups of the aggregation above the region (see [`clusters_groups`]): a grouping
    /// column of the probe side that the join equates with a build key groups like the key.
    fn clusters_groups(
        &self,
        build: &DPPlan,
        edge_indices: &[usize],
        cardinality: f64,
        shared: SharedBuilds,
    ) -> bool {
        let Some(grouping) = &self.grouping else {
            return false;
        };
        let in_build = |column: &StableColumn| build.join_set.contains(column.relation_id);
        let mut keys = vec![];
        let mut equated = HashMap::new();
        for &index in edge_indices {
            let Some(edge) = self.query_graph.edges.get(index) else {
                return false;
            };
            for (a, b) in &edge.equi_pairs {
                let (key, other) = match (in_build(a), in_build(b)) {
                    (true, false) => (a, b),
                    (false, true) => (b, a),
                    _ => return false,
                };
                let key = (key.relation_id, key.column_index);
                keys.push(key);
                equated.insert((other.relation_id, other.column_index), key);
            }
        }
        let columns = grouping
            .columns
            .iter()
            .map(|column| {
                let column = (*column)?;
                if build.join_set.contains(column.0) {
                    Some(column)
                } else {
                    equated.get(&column).copied()
                }
            })
            .collect::<Vec<_>>();
        if keys.is_empty() || columns.iter().all(Option::is_none) {
            return false;
        }
        let sets = GroupingSet::of_sets(&grouping.sets, &columns, &grouping.distinct);
        clusters_groups(
            rows(cardinality),
            rows(build.cardinality),
            &keys,
            &sets,
            shared.partitions,
            |columns| Ok(self.combinations(build, columns)),
        )
        .unwrap_or(false)
    }

    /// The distinct combinations of `columns`, of relations of `build`, among its rows: those of
    /// each relation's columns among the rows its filters keep, multiplied, and at most the rows.
    fn combinations(&self, build: &DPPlan, columns: &[RelationColumn]) -> Option<usize> {
        let mut by_relation: Vec<(usize, Vec<StableColumn>)> = vec![];
        for &(relation_id, column_index) in columns {
            let column = StableColumn {
                relation_id,
                column_index,
                name: String::new(),
            };
            match by_relation.iter_mut().find(|(id, _)| *id == relation_id) {
                Some((_, columns)) => columns.push(column),
                None => by_relation.push((relation_id, vec![column])),
            }
        }
        let mut product = 1.0;
        for (_, columns) in &by_relation {
            let columns = columns.iter().collect::<Vec<_>>();
            product *= self.cardinality_estimator.key_distinct(&columns)?;
        }
        Some(rows(product.min(build.cardinality)).max(1))
    }
}

/// `rows` estimated rows as a count.
fn rows(rows: f64) -> usize {
    if rows.is_finite() && rows > 0.0 {
        rows.round() as usize
    } else {
        0
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::common::Statistics;
    use datafusion::common::stats::Precision;
    use datafusion::logical_expr::Operator;
    use datafusion::physical_expr::PhysicalExpr;
    use datafusion::physical_expr::expressions::{BinaryExpr, Column};
    use datafusion::physical_plan::empty::EmptyExec;

    use super::*;
    use crate::join_reorder::JoinReorderOptions;
    use crate::join_reorder::graph::{JoinEdge, QueryGraph, RelationNode};
    use crate::join_reorder::join_set::JoinSet;

    /// Facts (relation 0) of `facts` rows joined by their column 0 to the key, column 0, of
    /// dimensions of `dimensions` rows each, whose keys are distinct and whose column 1 holds
    /// `names` values.
    fn star(facts: f64, dimensions: &[f64], names: usize) -> QueryGraph {
        let schema = Arc::new(Schema::new(vec![
            Field::new("key", DataType::Int64, false),
            Field::new("name", DataType::Int64, false),
        ]));
        let mut graph = QueryGraph::new();
        for (relation_id, &rows) in std::iter::once(&facts).chain(dimensions).enumerate() {
            let mut statistics = Statistics::new_unknown(&schema);
            statistics.num_rows = Precision::Inexact(rows as usize);
            if relation_id > 0 {
                statistics.column_statistics[0].distinct_count = Precision::Inexact(rows as usize);
                statistics.column_statistics[1].distinct_count =
                    Precision::Inexact(names.min(rows as usize));
            }
            graph.add_relation(RelationNode::new(
                Arc::new(EmptyExec::new(Arc::clone(&schema))),
                relation_id,
                rows,
                rows,
                statistics,
            ));
        }
        for relation_id in 1..=dimensions.len() {
            let column = |relation_id| StableColumn {
                relation_id,
                column_index: 0,
                name: format!("R{relation_id}.C0"),
            };
            let filter = Arc::new(BinaryExpr::new(
                Arc::new(Column::new("key", 0)) as Arc<dyn PhysicalExpr>,
                Operator::Eq,
                Arc::new(Column::new("key", 0)) as Arc<dyn PhysicalExpr>,
            ));
            let edge = JoinEdge::new(
                JoinSet::new_singleton(0).unwrap(),
                JoinSet::new_singleton(relation_id).unwrap(),
                filter,
                JoinType::Inner,
                vec![(column(0), column(relation_id))],
            );
            graph.add_edge(edge).unwrap();
        }
        graph
    }

    /// The mode in which `dimension` builds a join with the facts of `graph`.
    fn mode(
        graph: QueryGraph,
        dimension: usize,
        grouping: Option<RegionGrouping>,
    ) -> PartitionMode {
        let options = JoinReorderOptions {
            partitions: 16,
            ..Default::default()
        };
        let mut enumerator = PlanEnumerator::new(graph, options).with_grouping(grouping);
        enumerator.ensure_leaf_plans().unwrap();
        let leaf = |relation| {
            Arc::clone(
                enumerator
                    .dp_table
                    .get(&JoinSet::new_singleton(relation).unwrap())
                    .unwrap(),
            )
        };
        let (build, probe) = (leaf(dimension), leaf(0));
        enumerator
            .join_build(&build, &probe, &[dimension - 1], probe.cardinality)
            .mode
    }

    #[test]
    fn a_collected_build_costs_the_columns_carried_through_a_join() {
        use crate::join_reorder::cardinality_estimator::SetStatistics;

        // The facts and both dimensions have two Int64 columns each. The second
        // dimension takes only two bytes a row on disk, but sixteen in the join.
        let mut graph = star(1000.0, &[1200.0, 10_000.0], 100);
        for (relation, bytes) in graph.relations.iter_mut().zip([16_000, 19_200, 20_000]) {
            relation.statistics.total_byte_size = Precision::Inexact(bytes);
        }
        let enumerator = PlanEnumerator::new(graph, JoinReorderOptions::default());
        let dimension = DPPlan::new_leaf(1, 1200.0)
            .unwrap()
            .with_width(enumerator.widths[1]);
        let dimension_builds = |rows| {
            let joined = DPPlan::new_join(
                JoinSet::new_singleton(0).unwrap(),
                JoinSet::new_singleton(2).unwrap(),
                vec![1],
                0.0,
                rows,
            )
            .with_width(enumerator.widths[0] + enumerator.widths[2])
            .with_mode(PartitionMode::CollectLeft);
            let (swap, (_, _, mode)) =
                enumerator.cheaper_order(&joined, &dimension, &[0], &SetStatistics::of_rows(rows));
            assert_eq!(mode, PartitionMode::CollectLeft);
            swap
        };
        // The 1,200 narrow rows beat 1,000 wide ones. A selective join still builds.
        assert!(dimension_builds(1000.0));
        assert!(!dimension_builds(500.0));
    }

    #[test]
    fn a_missing_width_is_not_evidence_of_compression() {
        let mut graph = star(1000.0, &[100.0], 10);
        graph.relations[0].statistics.total_byte_size = Precision::Inexact(4000);
        let enumerator = PlanEnumerator::new(graph, JoinReorderOptions::default());
        let facts = DPPlan::new_leaf(0, 1000.0).unwrap();
        let dimension = DPPlan::new_leaf(1, 100.0).unwrap();
        // Both count as mean width. Only the facts have a byte estimate to correct.
        assert_eq!(
            enumerator
                .join_build(&facts, &dimension, &[0], 100.0)
                .min_width,
            4.0
        );
        assert_eq!(
            enumerator
                .join_build(&dimension, &facts, &[0], 100.0)
                .min_width,
            0.0
        );
    }

    #[test]
    fn builds_below_the_thresholds_are_collected() {
        let graph = star(100_000.0, &[1000.0], 1000);
        assert_eq!(mode(graph, 1, None), PartitionMode::CollectLeft);
    }

    #[test]
    fn builds_with_fewer_rows_than_a_probe_partition_are_shared() {
        // 500,000 rows of 16 bytes and their entries take 24 MB.
        let shared = star(100_000_000.0, &[500_000.0], 1000);
        assert_eq!(mode(shared, 1, None), PartitionMode::CollectLeft);
        let partitioned = star(5_000_000.0, &[500_000.0], 1000);
        assert_eq!(mode(partitioned, 1, None), PartitionMode::Partitioned);
    }

    /// An aggregation above the join groups by a column of the dimension: by its key, or by a name
    /// of each key, partitioning the join by the key holds each group in one partition; by one of
    /// ten categories, each group's keys reach every partition.
    #[test]
    fn builds_whose_keys_cluster_the_groups_above_stay_partitioned() {
        let grouped = |column, names| {
            let grouping = RegionGrouping {
                columns: vec![Some((1, column))],
                distinct: vec![None],
                sets: vec![vec![false]],
            };
            mode(star(100_000_000.0, &[500_000.0], names), 1, Some(grouping))
        };
        assert_eq!(grouped(0, 500_000), PartitionMode::Partitioned);
        assert_eq!(grouped(1, 500_000), PartitionMode::Partitioned);
        assert_eq!(grouped(1, 10), PartitionMode::CollectLeft);
    }
}
