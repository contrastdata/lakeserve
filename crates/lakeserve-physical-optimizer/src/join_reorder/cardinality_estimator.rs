//! The estimates of the join reorder: the statistics of each set of relations that it joins,
//! built join by join with the session's estimate of an equi-join (see [`join_statistics`]).
//!
//! The reorder asks the function that the statistics registry estimates every join of a plan
//! with, for each join it considers, with the statistics of the plans it joins: as Trino's
//! `ReorderJoins` asks the `StatsCalculator` that serves every other rule, and Spark's
//! `JoinReorderDP` the `JoinEstimation` that estimates every join. So the reorder plans by the
//! estimates that the rules after it read, and an improvement of the estimate of joins reaches
//! both. The statistics of a set are those of the plan that joins it, as each candidate's are in
//! Trino's and Spark's memo.

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::common::stats::Precision;
use datafusion::common::{ColumnStatistics, JoinType, NullEquality, ScalarValue, Statistics};
use log::trace;

use self::residuals::{Residual, join_residual, residuals};
use crate::join_reorder::graph::{QueryGraph, RelationNode, StableColumn};
use crate::join_reorder::join_set::JoinSet;
use crate::statistics::column_groups::relation_group_domain;
use crate::statistics::{
    Joined, KeyLineage, SideKey, cross_statistics, join_statistics, scaled_statistics,
};

mod residuals;

/// A column of a relation of a graph: the relation's id and the column's index in it.
type RelationKey = (usize, usize);

/// The statistics of a set of relations joined: its rows, and the statistics and lineage of the
/// columns of its relations that the graph's equalities join on and its other conditions read.
#[derive(Debug, Clone)]
pub struct SetStatistics {
    /// The key columns, in the order of the columns of `statistics`.
    columns: Vec<RelationKey>,
    statistics: Statistics,
    /// The lineage of each key column.
    lineage: Vec<KeyLineage>,
    /// The rows the set is expected to hold, of which the rows of `statistics` are the count:
    /// neither rounded nor clamped to one (see [`Joined::expected`]). The count is what every
    /// rule after the reorder reads, and the reorder reports; the expectation, which joins
    /// carry from set to set, is what the reorder costs plans by. A count clamped to one row
    /// and joined again would make each set above a very selective join several times larger
    /// than expected, the more so the earlier the join, and the reorder would put it last.
    expected: f64,
    /// The pairs of rows that the equalities of the join that made the set are expected to match
    /// (see [`Joined::pairs`]), at least `expected`. The rows of a set are those of every order
    /// that joins it; the pairs are those of the order it was joined in.
    pairs: f64,
}

impl SetStatistics {
    /// Statistics of `rows` rows that know nothing of their columns.
    pub fn of_rows(rows: f64) -> Self {
        Self {
            columns: vec![],
            statistics: Statistics {
                num_rows: Precision::Inexact(count(rows)),
                total_byte_size: Precision::Absent,
                column_statistics: vec![],
            },
            lineage: vec![],
            expected: expected(rows),
            pairs: expected(rows),
        }
    }

    pub fn rows(&self) -> f64 {
        self.statistics
            .num_rows
            .get_value()
            .map_or(0.0, |&rows| rows as f64)
    }

    /// The rows the set is expected to hold (see [`SetStatistics::expected`]).
    pub fn expected(&self) -> f64 {
        self.expected
    }

    /// The pairs of rows that the join that made the set matches on its equalities, of which its
    /// filter keeps the rows of the set (see [`SetStatistics::pairs`]).
    pub fn pairs(&self) -> f64 {
        self.pairs.max(self.expected)
    }

    /// The expected rows as a fraction of the counted ones: below one where the count was clamped
    /// up to a row, about one otherwise.
    fn fraction(&self) -> f64 {
        let rows = self.rows();
        if rows > 0.0 {
            self.expected / rows
        } else {
            1.0
        }
    }

    /// The pairs of rows the join that made the set matches, where it holds `expected` rows
    /// instead. More rows than the estimate take as many more pairs. Fewer may be of a filter
    /// that keeps fewer pairs as well as of keys that match fewer, so they leave the pairs of a
    /// filter as they are: a join is not cheap for what it drops after matching it.
    fn pairs_of(&self, expected: f64) -> f64 {
        if self.pairs <= self.expected {
            expected
        } else if self.expected > 0.0 {
            self.pairs * (expected / self.expected).max(1.0)
        } else {
            self.pairs.max(expected)
        }
    }

    /// These statistics of `rows` rows, as an operator that keeps `rows` of them has them: what
    /// the history observed of a set.
    pub fn with_rows(&self, rows: f64) -> Self {
        self.with_expected(rows, rows)
    }

    /// These statistics of `rows` rows, of which `expected` are expected: a corrected estimate.
    pub fn with_expected(&self, rows: f64, expected: f64) -> Self {
        let expected = self::expected(expected);
        Self {
            statistics: scaled_statistics(&self.statistics, count(rows)),
            pairs: self.pairs_of(expected),
            expected,
            ..self.clone()
        }
    }

    /// The distinct values of key column `column` in these rows, as the statistics of the plan
    /// that joins the set count them, if they do.
    pub fn distinct(&self, column: &StableColumn) -> Option<f64> {
        let index = self.position((column.relation_id, column.column_index))?;
        let distinct = *self.statistics.column_statistics[index]
            .distinct_count
            .get_value()?;
        Some((distinct as f64).clamp(1.0, self.rows().max(1.0)))
    }

    /// The least and greatest values of key column `column` in these rows, as the statistics of
    /// the plan that joins the set bound them, if they do.
    pub fn bounds(&self, column: &StableColumn) -> Option<(&ScalarValue, &ScalarValue)> {
        let index = self.position((column.relation_id, column.column_index))?;
        let column = &self.statistics.column_statistics[index];
        Some((column.min_value.get_value()?, column.max_value.get_value()?))
    }

    fn position(&self, key: RelationKey) -> Option<usize> {
        self.columns.iter().position(|&column| column == key)
    }

    /// The key `key` of this side of a join, with `unknown` lineage if it holds no such column.
    fn side<'a>(&'a self, key: RelationKey, unknown: &'a KeyLineage) -> SideKey<'a> {
        let index = self.position(key);
        SideKey {
            index,
            lineage: index.map_or(unknown, |index| &self.lineage[index]),
        }
    }
}

/// `rows` estimated rows as an expectation: none where they are not a number of rows.
fn expected(rows: f64) -> f64 {
    if rows.is_finite() && rows > 0.0 {
        rows
    } else {
        0.0
    }
}

/// `rows` estimated rows as a count, at least one where there are any, as PostgreSQL clamps an
/// estimate of rows.
fn count(rows: f64) -> usize {
    if rows.is_finite() && rows > 0.0 {
        (rows.round() as usize).max(1)
    } else {
        0
    }
}

/// The estimates of the joins of a query graph.
pub struct CardinalityEstimator {
    graph: QueryGraph,
    /// Mapping from (relation_id, column_index) to initial distinct_count
    initial_distinct_counts: HashMap<StableColumn, f64>,
    /// The statistics of each relation, by its id.
    leaves: HashMap<usize, Arc<SetStatistics>>,
    /// The conditions of the edges besides their equalities.
    residuals: Vec<Residual>,
}

impl CardinalityEstimator {
    pub fn new(graph: QueryGraph) -> Self {
        let residuals = residuals(&graph);
        let mut keys: HashMap<usize, Vec<usize>> = HashMap::new();
        let equalities = graph
            .edges
            .iter()
            .flat_map(|edge| edge.equi_pairs.iter().flat_map(|(a, b)| [a, b]))
            .map(|column| (column.relation_id, column.column_index));
        let read = residuals
            .iter()
            .flat_map(|residual| residual.columns.iter().copied());
        for (relation, index) in equalities.chain(read) {
            let columns = keys.entry(relation).or_default();
            if !columns.contains(&index) {
                columns.push(index);
            }
        }
        let leaves = graph
            .relations
            .iter()
            .map(|relation| {
                let columns = keys
                    .get(&relation.relation_id)
                    .map_or(&[][..], Vec::as_slice);
                (
                    relation.relation_id,
                    Arc::new(leaf_statistics(relation, columns)),
                )
            })
            .collect();
        let mut estimator = Self {
            graph,
            initial_distinct_counts: HashMap::new(),
            leaves,
            residuals,
        };
        estimator.populate_initial_distinct_counts();
        estimator
    }

    /// The statistics of relation `relation_id`.
    pub fn leaf(&self, relation_id: usize) -> Arc<SetStatistics> {
        self.leaves.get(&relation_id).cloned().unwrap_or_else(|| {
            let rows = self
                .graph
                .get_relation(relation_id)
                .map_or(1.0, |relation| relation.initial_cardinality);
            Arc::new(SetStatistics::of_rows(rows))
        })
    }

    /// The statistics of sets `left` and `right` joined by `edges`, as the session estimates the
    /// join that the reorder builds of them: on the equalities of the edges between them, less
    /// those that each side already holds equal to another (see
    /// `Reconstructor::build_join_conditions`), and the other conditions that it is the first join
    /// to hold the relations of, of the join type and null equality of the edges.
    /// Above an inner join, each key holds the leaves of the key it is equated with, as
    /// `column_origins` finds them through the join.
    pub fn join(
        &self,
        (left_set, left): (JoinSet, &SetStatistics),
        (right_set, right): (JoinSet, &SetStatistics),
        edges: &[usize],
    ) -> SetStatistics {
        let join_type = self
            .graph
            .join_type_for_edges(edges)
            .unwrap_or(JoinType::Inner);
        let null_equality = edges
            .iter()
            .find_map(|&index| self.graph.edges.get(index))
            .map_or(NullEquality::NullEqualsNothing, |edge| edge.null_equality);
        let on = self.join_keys(left_set, right_set, edges);
        let unknown = KeyLineage::default();
        let keys = on
            .iter()
            .map(|&(l, r)| (left.side(l, &unknown), right.side(r, &unknown)))
            .collect::<Vec<_>>();
        let residual = join_residual(
            &self.graph,
            &self.residuals,
            (left_set, left),
            (right_set, right),
        );
        let filter = residual.as_ref().map(|residual| residual.filter());
        let Joined {
            rows,
            expected,
            pairs,
            columns: column_statistics,
        } = join_statistics(
            join_type,
            null_equality,
            &left.statistics,
            &right.statistics,
            &keys,
            filter.as_ref(),
        )
        .unwrap_or_else(|| {
            let (rows, columns) = cross_statistics(join_type, &left.statistics, &right.statistics);
            Joined {
                rows,
                expected: rows as f64,
                pairs: rows as f64,
                columns,
            }
        });
        // The join's rows are as many in proportion as each side's that they grow with: an inner
        // join's with both sides', a semi join's with both the side it keeps and the matches of
        // the other, an outer or anti join's with the side it keeps.
        let (left_fraction, right_fraction) = match join_type {
            JoinType::Inner | JoinType::LeftSemi | JoinType::RightSemi => {
                (left.fraction(), right.fraction())
            }
            JoinType::Left | JoinType::LeftAnti | JoinType::LeftMark => (left.fraction(), 1.0),
            JoinType::Right | JoinType::RightAnti | JoinType::RightMark => (1.0, right.fraction()),
            JoinType::Full => (1.0, 1.0),
        };
        let expected = expected * left_fraction * right_fraction;
        let pairs = pairs * left_fraction * right_fraction;
        let keeps_left = !matches!(
            join_type,
            JoinType::RightSemi | JoinType::RightAnti | JoinType::RightMark
        );
        let keeps_right = !matches!(
            join_type,
            JoinType::LeftSemi | JoinType::LeftAnti | JoinType::LeftMark
        );
        let (mut columns, mut lineage) = (vec![], vec![]);
        for (kept, side) in [(keeps_left, left), (keeps_right, right)] {
            if kept {
                columns.extend_from_slice(&side.columns);
                lineage.extend(side.lineage.iter().map(KeyLineage::above_join));
            }
        }
        if join_type == JoinType::Inner {
            for &(l, r) in &on {
                if let (Some(li), Some(ri)) = (left.position(l), right.position(r)) {
                    lineage[li].equate(&right.lineage[ri]);
                    lineage[left.columns.len() + ri].equate(&left.lineage[li]);
                }
            }
        }
        // A mark join's column is none of the keys.
        let column_statistics = column_statistics.into_iter().take(columns.len()).collect();
        SetStatistics {
            columns,
            statistics: Statistics {
                num_rows: Precision::Inexact(rows),
                total_byte_size: Precision::Absent,
                column_statistics,
            },
            lineage,
            expected,
            pairs,
        }
    }

    /// The statistics of `set` joined in one order, for an estimate of its rows that no plan
    /// joins: from its lowest relation, each next the lowest that edges join to those before, or
    /// else the lowest left.
    pub fn estimate(&self, set: JoinSet) -> SetStatistics {
        let mut relations = set.iter();
        let Some(first) = relations.next() else {
            return SetStatistics::of_rows(0.0);
        };
        let mut pending = relations.collect::<Vec<_>>();
        let Ok(mut joined) = JoinSet::new_singleton(first) else {
            return SetStatistics::of_rows(0.0);
        };
        let mut statistics = self.leaf(first).as_ref().clone();
        while !pending.is_empty() {
            let next = pending
                .iter()
                .position(|&relation| {
                    JoinSet::new_singleton(relation).is_ok_and(|next| {
                        !self
                            .graph
                            .get_connecting_edge_indices(joined, next)
                            .is_empty()
                    })
                })
                .unwrap_or(0);
            let relation = pending.remove(next);
            let Ok(next) = JoinSet::new_singleton(relation) else {
                break;
            };
            let edges = self.graph.get_connecting_edge_indices(joined, next);
            let leaf = self.leaf(relation);
            statistics = if self.graph.is_join_pair_legal(joined, next, &edges) {
                self.join((joined, &statistics), (next, &leaf), &edges)
            } else {
                self.join((next, &leaf), (joined, &statistics), &edges)
            };
            joined |= next;
        }
        trace!(
            "CardinalityEstimator: {set:?} estimated at {} rows",
            statistics.rows()
        );
        statistics
    }

    /// The equalities of `edges` that a join of `left` and `right` joins on, as the reorder
    /// builds its keys: each pair of columns of the two sides, in the order of the edges, but
    /// those whose columns each side holds equal to those of a pair before.
    fn join_keys(
        &self,
        left: JoinSet,
        right: JoinSet,
        edges: &[usize],
    ) -> Vec<(RelationKey, RelationKey)> {
        let (left_equal, right_equal) = (self.equalities(left), self.equalities(right));
        let mut on: Vec<(RelationKey, RelationKey)> = vec![];
        for edge in edges
            .iter()
            .filter_map(|&index| self.graph.edges.get(index))
        {
            for (a, b) in &edge.equi_pairs {
                let (a, b) = (
                    (a.relation_id, a.column_index),
                    (b.relation_id, b.column_index),
                );
                let (l, r) = if left.contains(a.0) && right.contains(b.0) {
                    (a, b)
                } else if left.contains(b.0) && right.contains(a.0) {
                    (b, a)
                } else {
                    continue;
                };
                let implied = on
                    .iter()
                    .any(|&(kl, kr)| left_equal.same(kl, l) && right_equal.same(kr, r));
                if !implied {
                    on.push((l, r));
                }
            }
        }
        on
    }

    /// The columns of the relations of `set` that its inner joins hold equal: the classes that
    /// the equalities of the inner edges within it connect.
    fn equalities(&self, set: JoinSet) -> Equalities {
        let mut equalities = Equalities::default();
        for edge in &self.graph.edges {
            if edge.join_type == JoinType::Inner && edge.join_set.is_subset(&set) {
                for (a, b) in &edge.equi_pairs {
                    equalities.union(
                        (a.relation_id, a.column_index),
                        (b.relation_id, b.column_index),
                    );
                }
            }
        }
        equalities
    }

    /// Populate initial distinct counts from query graph statistics.
    fn populate_initial_distinct_counts(&mut self) {
        for relation in &self.graph.relations {
            let relation_id = relation.relation_id;
            let column_stats = &relation.statistics.column_statistics;
            for (column_index, stats) in column_stats.iter().enumerate() {
                let Some(&count) = stats.distinct_count.get_value() else {
                    continue;
                };
                let stable_col = StableColumn {
                    relation_id,
                    column_index,
                    name: format!("col_{}", column_index),
                };
                self.initial_distinct_counts
                    .insert(stable_col, count as f64);
            }
        }
    }

    /// The distinct combinations of `keys`, columns of one relation, among the rows its local
    /// filters keep: a column's distinct values, or the combinations its table counts of several,
    /// and at most the rows.
    pub fn key_distinct(&self, keys: &[&StableColumn]) -> Option<f64> {
        let id = keys.first()?.relation_id;
        if keys.iter().any(|key| key.relation_id != id) {
            return None;
        }
        let rows = self.graph.get_relation(id)?.initial_cardinality;
        let distinct = match keys {
            [key] => *self.initial_distinct_counts.get(key)?,
            _ => self.group_domain(keys).or_else(|| {
                keys.iter().try_fold(1.0, |product, key| {
                    Some(product * self.initial_distinct_counts.get(key)?)
                })
            })?,
        };
        (rows.is_finite() && rows > 0.0).then(|| distinct.clamp(1.0, rows))
    }

    /// The combinations of `keys` that the statistics of their table count or bound, if they are
    /// several columns of one relation.
    fn group_domain(&self, keys: &[&StableColumn]) -> Option<f64> {
        let id = keys.first()?.relation_id;
        if keys.iter().any(|key| key.relation_id != id) {
            return None;
        }
        let mut columns = keys.iter().map(|key| key.column_index).collect::<Vec<_>>();
        columns.sort_unstable();
        columns.dedup();
        if columns.len() < 2 {
            return None;
        }
        let relation = self.graph.get_relation(id)?;
        let domain = relation_group_domain(&relation.plan, &columns)
            .ok()
            .flatten()?;
        Some(domain as f64)
    }
}

/// The statistics of `relation` and its key `columns`: the session's, as the rules after the
/// reorder read them of the relation's plan, if the reorder has the session's statistics, and
/// else its own.
fn leaf_statistics(relation: &RelationNode, columns: &[usize]) -> SetStatistics {
    let (rows, all) = match &relation.session_statistics {
        Some(statistics) => (
            statistics.num_rows.get_value().copied(),
            &statistics.column_statistics,
        ),
        None => (None, &relation.statistics.column_statistics),
    };
    let rows = rows.unwrap_or_else(|| count(relation.initial_cardinality));
    SetStatistics {
        expected: rows as f64,
        pairs: rows as f64,
        columns: columns
            .iter()
            .map(|&index| (relation.relation_id, index))
            .collect(),
        statistics: Statistics {
            num_rows: Precision::Inexact(rows),
            total_byte_size: Precision::Absent,
            column_statistics: columns
                .iter()
                .map(|&index| {
                    all.get(index)
                        .cloned()
                        .unwrap_or_else(ColumnStatistics::new_unknown)
                })
                .collect(),
        },
        lineage: columns
            .iter()
            .map(|&index| KeyLineage::of(&relation.plan, index).unwrap_or_default())
            .collect(),
    }
}

/// Classes of columns held equal.
#[derive(Debug, Default)]
struct Equalities {
    parents: HashMap<RelationKey, RelationKey>,
}

impl Equalities {
    fn find(&self, mut key: RelationKey) -> RelationKey {
        while let Some(&parent) = self.parents.get(&key) {
            if parent == key {
                break;
            }
            key = parent;
        }
        key
    }

    fn union(&mut self, a: RelationKey, b: RelationKey) {
        let (a, b) = (self.find(a), self.find(b));
        if a != b {
            self.parents.insert(a, b);
        }
    }

    fn same(&self, a: RelationKey, b: RelationKey) -> bool {
        a == b || self.find(a) == self.find(b)
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::sync::Arc;

    use datafusion::common::{JoinType, NullEquality, Result};
    use datafusion::logical_expr::Operator;
    use datafusion::physical_expr::PhysicalExpr;
    use datafusion::physical_expr::expressions::{BinaryExpr, Column, lit};
    use datafusion::physical_plan::ExecutionPlan;
    use datafusion::physical_plan::filter::FilterExec;
    use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
    use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};

    use super::*;
    use crate::join_reorder::graph::JoinEdge;
    use crate::statistics::statistics_registry;
    use crate::statistics::tests::table;

    fn session(plan: &Arc<dyn ExecutionPlan>) -> Result<Arc<Statistics>> {
        StatisticsContext::new_with_registry(statistics_registry())
            .compute(plan.as_ref(), &StatisticsArgs::new())
    }

    fn column(plan: &Arc<dyn ExecutionPlan>, index: usize) -> Arc<dyn PhysicalExpr> {
        Arc::new(Column::new(plan.schema().field(index).name(), index))
    }

    /// `plan` filtered to the rows whose column `index` is 1.
    fn equals_one(plan: Arc<dyn ExecutionPlan>, index: usize) -> Result<Arc<dyn ExecutionPlan>> {
        let predicate = Arc::new(BinaryExpr::new(
            column(&plan, index),
            Operator::Eq,
            lit(1i64),
        ));
        Ok(Arc::new(FilterExec::try_new(predicate, plan)?))
    }

    fn hash_join(
        left: Arc<dyn ExecutionPlan>,
        right: Arc<dyn ExecutionPlan>,
        on: &[(usize, usize)],
        join_type: JoinType,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let on = on
            .iter()
            .map(|&(l, r)| (column(&left, l), column(&right, r)))
            .collect();
        Ok(Arc::new(HashJoinExec::try_new(
            left,
            right,
            on,
            None,
            &join_type,
            None,
            PartitionMode::Partitioned,
            NullEquality::NullEqualsNothing,
            false,
        )?))
    }

    fn key(relation_id: usize, column_index: usize) -> StableColumn {
        StableColumn {
            relation_id,
            column_index,
            name: StableColumn::format_stable_name(relation_id, column_index),
        }
    }

    /// An edge of a test graph: its two relations, the pairs of their columns it equates, and its
    /// join type.
    type Edge<'a> = (usize, usize, &'a [(usize, usize)], JoinType);

    /// A graph of `plans`, with the session's statistics, and `edges`.
    fn graph(plans: &[Arc<dyn ExecutionPlan>], edges: &[Edge<'_>]) -> Result<QueryGraph> {
        let mut graph = QueryGraph::new();
        for (id, plan) in plans.iter().enumerate() {
            let statistics = session(plan)?;
            let rows = *statistics.num_rows.get_value().unwrap() as f64;
            graph.add_relation(
                RelationNode::new(
                    Arc::clone(plan),
                    id,
                    rows,
                    rows,
                    statistics.as_ref().clone(),
                )
                .with_session_statistics(Some(statistics)),
            );
        }
        for &(left, right, pairs, join_type) in edges {
            let equi_pairs = pairs
                .iter()
                .map(|&(l, r)| (key(left, l), key(right, r)))
                .collect::<Vec<_>>();
            let filter = equi_pairs
                .iter()
                .map(|(l, r)| {
                    Arc::new(BinaryExpr::new(
                        Arc::new(Column::new(&l.name, l.column_index)),
                        Operator::Eq,
                        Arc::new(Column::new(&r.name, r.column_index)),
                    )) as Arc<dyn PhysicalExpr>
                })
                .reduce(|a, b| Arc::new(BinaryExpr::new(a, Operator::And, b)))
                .unwrap_or_else(|| lit(true));
            graph.add_edge(JoinEdge::new(
                JoinSet::new_singleton(left)?,
                JoinSet::new_singleton(right)?,
                filter,
                join_type,
                equi_pairs,
            ))?;
        }
        Ok(graph)
    }

    fn set(relations: &[usize]) -> JoinSet {
        JoinSet::from_iter(relations.iter().copied()).unwrap()
    }

    fn rows(plan: &Arc<dyn ExecutionPlan>) -> Result<f64> {
        Ok(*session(plan)?.num_rows.get_value().unwrap() as f64)
    }

    #[test]
    fn a_join_is_estimated_as_the_session_estimates_it() -> Result<()> {
        // A third of 1000 orders, and a fiftieth of their 4000 line items.
        let orders = equals_one(table("o", 1000, &[1000, 3]), 1)?;
        let lineitem = equals_one(table("l", 4000, &[1000, 50]), 1)?;
        let estimator = CardinalityEstimator::new(graph(
            &[Arc::clone(&lineitem), Arc::clone(&orders)],
            &[(0, 1, &[(0, 0)], JoinType::Inner)],
        )?);
        let joined = estimator.join(
            (set(&[0]), &estimator.leaf(0)),
            (set(&[1]), &estimator.leaf(1)),
            &[0],
        );
        let session = rows(&hash_join(lineitem, orders, &[(0, 0)], JoinType::Inner)?)?;
        assert_eq!(joined.rows(), session);
        Ok(())
    }

    #[test]
    fn joins_above_joins_are_estimated_from_the_statistics_of_the_joins_below() -> Result<()> {
        // Three relations on one key, each pair joined by an edge: above the join of the first
        // two, the third joins on one of the two equalities, the other one implied.
        let a = equals_one(table("a", 1000, &[500, 4]), 1)?;
        let b = table("b", 4000, &[800, 10]);
        let c = equals_one(table("c", 20_000, &[1000, 20]), 1)?;
        let estimator = CardinalityEstimator::new(graph(
            &[Arc::clone(&a), Arc::clone(&b), Arc::clone(&c)],
            &[
                (0, 1, &[(0, 0)], JoinType::Inner),
                (1, 2, &[(0, 0)], JoinType::Inner),
                (0, 2, &[(0, 0)], JoinType::Inner),
            ],
        )?);
        let ab = estimator.join(
            (set(&[0]), &estimator.leaf(0)),
            (set(&[1]), &estimator.leaf(1)),
            &[0],
        );
        let abc = estimator.join(
            (set(&[0, 1]), &ab),
            (set(&[2]), &estimator.leaf(2)),
            &[1, 2],
        );
        let session = rows(&hash_join(
            hash_join(a, b, &[(0, 0)], JoinType::Inner)?,
            c,
            &[(2, 0)],
            JoinType::Inner,
        )?)?;
        assert_eq!(abc.rows(), session);
        assert_eq!(estimator.estimate(set(&[0, 1, 2])).rows(), session);
        Ok(())
    }

    #[test]
    fn joins_above_a_join_expected_below_a_row_keep_its_fraction() -> Result<()> {
        // Ten rows of a and ten of b, each of ten thousand values of their key: they are expected
        // to match a hundredth of a row. The session counts one row, as it does again for each
        // join above, while the rows the joins are expected to hold stay a hundredth of what they
        // count, whichever order they join in.
        let a = equals_one(table("a", 10_000, &[10_000, 1000]), 1)?;
        let b = equals_one(table("b", 10_000, &[10_000, 1000]), 1)?;
        let c = table("c", 1_000_000, &[10_000]);
        let estimator = CardinalityEstimator::new(graph(
            &[Arc::clone(&a), Arc::clone(&b), Arc::clone(&c)],
            &[
                (0, 1, &[(0, 0)], JoinType::Inner),
                (1, 2, &[(0, 0)], JoinType::Inner),
            ],
        )?);
        let ab = estimator.join(
            (set(&[0]), &estimator.leaf(0)),
            (set(&[1]), &estimator.leaf(1)),
            &[0],
        );
        let session = rows(&hash_join(
            Arc::clone(&a),
            Arc::clone(&b),
            &[(0, 0)],
            JoinType::Inner,
        )?)?;
        assert_eq!((ab.rows(), session), (1.0, 1.0));
        assert!((ab.expected() - 0.01).abs() < 1e-9, "{}", ab.expected());

        let abc = estimator.join((set(&[0, 1]), &ab), (set(&[2]), &estimator.leaf(2)), &[1]);
        let session = rows(&hash_join(
            hash_join(a, b, &[(0, 0)], JoinType::Inner)?,
            c,
            &[(2, 0)],
            JoinType::Inner,
        )?)?;
        assert_eq!(abc.rows(), session);
        assert!((abc.expected() - abc.rows() * 0.01).abs() < 1e-9);

        // Joined b and c first, the three are expected to hold as many rows.
        let bc = estimator.join(
            (set(&[1]), &estimator.leaf(1)),
            (set(&[2]), &estimator.leaf(2)),
            &[1],
        );
        let bca = estimator.join((set(&[0]), &estimator.leaf(0)), (set(&[1, 2]), &bc), &[0]);
        assert!(
            (bca.expected() - abc.expected()).abs() <= 0.01 * abc.expected(),
            "{} {}",
            bca.expected(),
            abc.expected()
        );
        Ok(())
    }

    #[test]
    fn semi_joins_keep_rows_of_the_side_they_keep() -> Result<()> {
        let orders = table("o", 1000, &[1000, 3]);
        let returns = equals_one(table("r", 300, &[100, 5]), 1)?;
        let estimator = CardinalityEstimator::new(graph(
            &[Arc::clone(&orders), Arc::clone(&returns)],
            &[(0, 1, &[(0, 0)], JoinType::LeftSemi)],
        )?);
        let joined = estimator.join(
            (set(&[0]), &estimator.leaf(0)),
            (set(&[1]), &estimator.leaf(1)),
            &[0],
        );
        let session = rows(&hash_join(orders, returns, &[(0, 0)], JoinType::LeftSemi)?)?;
        assert_eq!(joined.rows(), session);
        assert!(joined.rows() <= 1000.0);
        Ok(())
    }

    #[test]
    fn a_join_on_no_key_keeps_the_product_of_its_sides() -> Result<()> {
        let estimator = CardinalityEstimator::new(graph(
            &[table("a", 1000, &[10]), table("b", 2000, &[10])],
            &[(0, 1, &[], JoinType::Inner)],
        )?);
        let joined = estimator.join(
            (set(&[0]), &estimator.leaf(0)),
            (set(&[1]), &estimator.leaf(1)),
            &[0],
        );
        assert_eq!(joined.rows(), 2_000_000.0);
        Ok(())
    }

    #[test]
    fn statistics_of_fewer_rows_hold_fewer_distinct_values() -> Result<()> {
        let estimator = CardinalityEstimator::new(graph(
            &[table("a", 1000, &[1000]), table("b", 1000, &[1000])],
            &[(0, 1, &[(0, 0)], JoinType::Inner)],
        )?);
        let observed = estimator.leaf(0).with_rows(10.0);
        assert_eq!(observed.rows(), 10.0);
        assert_eq!(
            observed.statistics.column_statistics[0].distinct_count,
            Precision::Inexact(10)
        );
        Ok(())
    }

    #[test]
    fn the_pairs_a_join_matches_follow_what_is_observed_of_its_rows() {
        let set = SetStatistics {
            pairs: 1000.0,
            ..SetStatistics::of_rows(100.0)
        };
        // More rows than estimated take as many more pairs, and fewer may be the filter's doing.
        assert_eq!(set.with_rows(200.0).pairs(), 2000.0);
        assert_eq!(set.with_rows(10.0).pairs(), 1000.0);
        assert_eq!(set.with_rows(0.0).pairs(), 1000.0);
        // A set counted as a row and expected to hold less has the pairs of what it expects.
        let set = SetStatistics {
            pairs: 1.0,
            ..SetStatistics::of_rows(1.0).with_expected(1.0, 0.1)
        };
        assert_eq!(set.with_expected(2.0, 0.2).pairs(), 2.0);
        // Without a filter the pairs are the rows.
        let set = SetStatistics::of_rows(100.0);
        assert_eq!(set.with_rows(10.0).pairs(), 10.0);
        assert_eq!(set.with_expected(1000.0, 900.0).pairs(), 900.0);
    }
}
