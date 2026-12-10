use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::expressions::BinaryExpr;
use log::trace;

use crate::join_reorder::graph::{JoinEdge, QueryGraph, StableColumn};
use crate::join_reorder::join_set::{JoinSet, JoinSetMap};
use crate::statistics::column_groups::relation_group_domain;
use crate::statistics::{composite_domain, table_distinct};

/// Heuristic selectivity for non-equi filter conditions
const HEURISTIC_FILTER_SELECTIVITY: f64 = 0.1;

/// Heuristic selectivity for *theta joins* (no equi-join keys, i.e. `equi_pairs` empty).
///
/// For safety in greedy join ordering, we assume such predicates are *not very selective*.
/// Under-estimating theta-join output can cause catastrophic join orders (e.g. joining two
/// dimensions on `!=` early, materializing a near-cross-product).
const HEURISTIC_THETA_JOIN_SELECTIVITY: f64 = 1.0;

/// What the conditions of a join beyond its equalities keep.
const RESIDUAL_SELECTIVITY: f64 = 0.8;

/// Represents a group of columns that have the same domain due to equi-joins.
#[derive(Debug, Default, Clone)]
pub struct EquivalenceSet {
    /// Set of stable columns that are equivalent to each other.
    pub columns: HashSet<StableColumn>,
    /// Estimated unique value count for this domain (Total Domain).
    pub t_dom_count: f64,
}

impl EquivalenceSet {
    pub fn new() -> Self {
        Self::default()
    }

    /// Add a column to the equivalence set.
    pub fn add_column(&mut self, stable_column: StableColumn) {
        self.columns.insert(stable_column);
    }

    /// Set T-dom count.
    pub fn set_t_dom_count(&mut self, count: f64) {
        self.t_dom_count = count;
    }

    /// Check if the equivalence set contains a specific column.
    pub fn contains(&self, stable_column: &StableColumn) -> bool {
        self.columns.contains(stable_column)
    }
}

/// Cardinality estimator.
pub struct CardinalityEstimator {
    graph: QueryGraph,
    /// Cache for computed cardinalities.
    cardinality_cache: JoinSetMap<f64>,
    /// List of equivalence sets.
    equivalence_sets: Vec<EquivalenceSet>,
    /// Fast lookup from stable column -> equivalence set index.
    column_to_equiv_set: HashMap<StableColumn, usize>,
    /// Mapping from (relation_id, column_index) to initial distinct_count
    initial_distinct_counts: HashMap<StableColumn, f64>,
    /// For each edge of the graph, the most combinations of its keys it matches: the rows of the
    /// side that holds the other's (see [`composite_domain`]).
    edge_key_rows: Vec<f64>,
    /// What joining on each edge keeps of the product of its sides, by edge index.
    edge_selectivity: Vec<f64>,
    /// The equalities of each edge, by edge index: the equivalence set of each and the
    /// relations it joins.
    edge_classes: Vec<Vec<ClassPair>>,
    /// The edges, those on most keys and then the least selective first: the order in which a
    /// set's edges join its relations.
    edge_order: Vec<usize>,
}

/// An equality of an edge: its equivalence set, if it has one, and the relations it joins.
#[derive(Debug, Clone, Copy)]
struct ClassPair {
    class: Option<usize>,
    left: usize,
    right: usize,
}

/// The relations of a set that the equalities joined so far hold equal, by equivalence set: the
/// components each set's equalities connect.
#[derive(Default)]
struct JoinedClasses {
    components: Vec<(usize, JoinSet)>,
}

impl JoinedClasses {
    /// The equivalence sets of those of `pairs` that join relations the equalities before held
    /// equal on its key already, each once: their equalities are implied, as `a = c` is by
    /// `a = b` and `b = c`.
    fn implied(&self, pairs: &[ClassPair]) -> Vec<usize> {
        let mut classes = vec![];
        for pair in pairs {
            let Some(class) = pair.class else {
                continue;
            };
            let held = self.components.iter().any(|(c, component)| {
                *c == class
                    && component.bits() & (1u64 << pair.left) != 0
                    && component.bits() & (1u64 << pair.right) != 0
            });
            if held && !classes.contains(&class) {
                classes.push(class);
            }
        }
        classes
    }

    /// Holds the relations of each of `pairs` equal on its key from now on.
    fn join(&mut self, pairs: &[ClassPair]) {
        for pair in pairs {
            let Some(class) = pair.class else {
                continue;
            };
            let mut merged = JoinSet::from_bits((1u64 << pair.left) | (1u64 << pair.right));
            self.components.retain(|(c, component)| {
                let touches = *c == class && !component.is_disjoint(&merged);
                if touches {
                    merged = merged.union(component);
                }
                !touches
            });
            self.components.push((class, merged));
        }
    }
}

impl CardinalityEstimator {
    pub fn new(graph: QueryGraph) -> Self {
        let mut estimator = Self {
            graph,
            cardinality_cache: JoinSetMap::default(),
            equivalence_sets: vec![],
            column_to_equiv_set: HashMap::new(),
            initial_distinct_counts: HashMap::new(),
            edge_key_rows: vec![],
            edge_selectivity: vec![],
            edge_classes: vec![],
            edge_order: vec![],
        };

        estimator.populate_initial_distinct_counts();
        estimator.init_equivalence_sets();
        estimator.edge_key_rows = estimator
            .graph
            .edges
            .iter()
            .map(|edge| estimator.edge_key_rows(edge))
            .collect();
        estimator.edge_selectivity = (0..estimator.graph.edges.len())
            .map(|index| estimator.compute_edge_selectivity(index))
            .collect();
        estimator.edge_classes = estimator
            .graph
            .edges
            .iter()
            .map(|edge| {
                edge.equi_pairs
                    .iter()
                    .map(|(left, right)| ClassPair {
                        class: estimator.column_to_equiv_set.get(left).copied(),
                        left: left.relation_id,
                        right: right.relation_id,
                    })
                    .collect()
            })
            .collect();
        let classes = |index: usize| {
            let mut classes = estimator.edge_classes[index]
                .iter()
                .filter_map(|pair| pair.class)
                .collect::<Vec<_>>();
            classes.sort_unstable();
            classes.dedup();
            classes.len()
        };
        let mut order = (0..estimator.graph.edges.len()).collect::<Vec<_>>();
        order.sort_by(|&a, &b| {
            classes(b)
                .cmp(&classes(a))
                .then(estimator.edge_selectivity[b].total_cmp(&estimator.edge_selectivity[a]))
                .then(a.cmp(&b))
        });
        estimator.edge_order = order;

        trace!(
            "CardinalityEstimator: Initialized with {} equivalence sets.",
            estimator.equivalence_sets.len()
        );
        for (i, set) in estimator.equivalence_sets.iter().enumerate() {
            trace!(
                "  - Set {}: TDom = {:.2}, Columns = {:?}",
                i,
                set.t_dom_count,
                set.columns
                    .iter()
                    .map(|c| format!("R{}.C{}", c.relation_id, c.column_index))
                    .collect::<Vec<_>>()
            );
        }

        estimator
    }

    /// Populate initial distinct counts from query graph statistics.
    fn populate_initial_distinct_counts(&mut self) {
        for relation in &self.graph.relations {
            let relation_id = relation.relation_id;
            let column_stats = &relation.statistics.column_statistics;
            for (column_index, stats) in column_stats.iter().enumerate() {
                let distinct_count = stats.distinct_count;
                let stable_col = StableColumn {
                    relation_id,
                    column_index,
                    name: format!("col_{}", column_index),
                };
                // DataFusion's distinct_count is a Precision enum
                let count_val = match distinct_count {
                    datafusion::common::stats::Precision::Exact(c) => c as f64,
                    datafusion::common::stats::Precision::Inexact(c) => c as f64,
                    datafusion::common::stats::Precision::Absent => continue, // Skip if absent
                };
                self.initial_distinct_counts.insert(stable_col, count_val);
            }
        }
    }

    /// Initialize equivalence sets from query graph.
    fn init_equivalence_sets(&mut self) {
        let mut sets: Vec<EquivalenceSet> = vec![];

        // Traverse all edges in the QueryGraph
        for edge in &self.graph.edges {
            // For each equi-join pair, merge columns into sets
            for (left_col, right_col) in &edge.equi_pairs {
                self.merge_columns_into_sets(&mut sets, left_col.clone(), right_col.clone());
            }
        }

        // After merging, estimate TDom for each set
        for set in &mut sets {
            self.estimate_tdom_for_set(set);
        }

        // Build a lookup map for fast edge selectivity estimation.
        let mut column_to_equiv_set = HashMap::new();
        for (idx, set) in sets.iter().enumerate() {
            for col in &set.columns {
                column_to_equiv_set.insert(col.clone(), idx);
            }
        }

        self.equivalence_sets = sets;
        self.column_to_equiv_set = column_to_equiv_set;
    }

    /// Merge two columns into equivalence sets using Union-Find like logic.
    fn merge_columns_into_sets(
        &self,
        sets: &mut Vec<EquivalenceSet>,
        col1: StableColumn,
        col2: StableColumn,
    ) {
        let mut idx1 = None;
        let mut idx2 = None;

        // Find which sets contain col1 and col2
        for (i, set) in sets.iter().enumerate() {
            if set.contains(&col1) {
                idx1 = Some(i);
            }
            if set.contains(&col2) {
                idx2 = Some(i);
            }
        }

        match (idx1, idx2) {
            (Some(i1), Some(i2)) => {
                // Both columns are in existing sets
                if i1 != i2 {
                    // They are in different sets, merge them
                    // To avoid borrowing issues, we need to be careful with indices
                    let (smaller_idx, larger_idx) = if i1 < i2 { (i1, i2) } else { (i2, i1) };

                    // Remove the set with larger index first to preserve smaller index
                    let set_to_merge = sets.remove(larger_idx);

                    // Merge into the set with smaller index
                    for col in set_to_merge.columns {
                        sets[smaller_idx].add_column(col);
                    }
                }
                // else: already in the same set, no action needed
            }
            (Some(i), None) => {
                // col1 is in a set, col2 is not
                sets[i].add_column(col2);
            }
            (None, Some(i)) => {
                // col2 is in a set, col1 is not
                sets[i].add_column(col1);
            }
            (None, None) => {
                // Neither column is in any set, create a new set
                let mut new_set = EquivalenceSet::new();
                new_set.add_column(col1);
                new_set.add_column(col2);
                sets.push(new_set);
            }
        }
    }

    /// The most combinations of its keys that `edge` matches: those of the side that holds the
    /// other's, by the distinct values their tables hold of each key (see [`composite_domain`]).
    /// A side's keys take at most as many combinations as its relations have rows, and as the
    /// statistics of their table count, if they are columns of one table.
    fn edge_key_rows(&self, edge: &JoinEdge) -> f64 {
        let relation = |column: &StableColumn| self.graph.get_relation(column.relation_id);
        let rows = |column: &StableColumn| relation(column).map_or(1.0, |r| r.base_cardinality);
        let distinct = |column: &StableColumn| {
            let relation = relation(column)?;
            table_distinct(&relation.plan, column.column_index)
                .ok()
                .flatten()
        };
        let (mut left, mut right) = (1.0_f64, 1.0_f64);
        let (mut left_keys, mut right_keys) = (vec![], vec![]);
        let mut distincts = vec![];
        for (a, b) in &edge.equi_pairs {
            let (l, r) = if edge.left_endpoint.bits() & (1u64 << a.relation_id) != 0 {
                (a, b)
            } else {
                (b, a)
            };
            left = left.max(rows(l));
            right = right.max(rows(r));
            left_keys.push(l);
            right_keys.push(r);
            distincts.push((distinct(l), distinct(r)));
        }
        let left = self
            .group_domain(&left_keys)
            .map_or(left, |group| left.min(group));
        let right = self
            .group_domain(&right_keys)
            .map_or(right, |group| right.min(group));
        let combinations = composite_domain(left as usize, right as usize, distincts);
        (combinations as f64).max(1.0)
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

    /// Estimate TDom (Total Domain) for an equivalence set: the most distinct values of any of
    /// its columns, as the session's statistics count them for a join where they do (see
    /// [`QueryGraph::key_domains`]), so that the set divides by the domain its edges do; else
    /// each column's distinct values at most its relation's rows before its filters, as PostgreSQL's
    /// `eqjoinsel` clamps each side's distinct values to its rows before taking the larger. A
    /// relation of few rows holds few of the key's values; it does not make the domain that small,
    /// which would match each of its rows to a share of all the other side's rows.
    fn estimate_tdom_for_set(&self, set: &mut EquivalenceSet) {
        let base_card = |column: &StableColumn| {
            self.graph
                .get_relation(column.relation_id)
                .map(|relation| relation.base_cardinality)
                .filter(|rows| rows.is_finite())
        };
        let known = set
            .columns
            .iter()
            .filter_map(|column| {
                if let Some(&domain) = self.graph.key_domains.get(column) {
                    return Some(domain);
                }
                let distinct = *self.initial_distinct_counts.get(column)?;
                Some(base_card(column).map_or(distinct, |rows| distinct.min(rows)))
            })
            .fold(None, |most: Option<f64>, distinct| {
                Some(most.map_or(distinct, |most| most.max(distinct)))
            });
        // Without statistics, the smallest relation's rows bound the values all of them share;
        // the largest would make the join look unrealistically selective.
        let tdom = known.unwrap_or_else(|| {
            set.columns
                .iter()
                .filter_map(base_card)
                .fold(f64::INFINITY, f64::min)
        });
        set.set_t_dom_count(if tdom.is_finite() { tdom.max(1.0) } else { 1.0 });
    }

    /// Estimate cardinality after joining a set of relations.
    pub fn estimate_cardinality(&mut self, join_set: JoinSet) -> Result<f64> {
        if let Some(card) = self.cardinality_cache.get(&join_set) {
            return Ok(*card);
        }

        let estimated_card = if join_set.cardinality() == 1 {
            // Single relation: Get initial cardinality from query graph
            let relation_id = join_set.iter().next().ok_or_else(|| {
                DataFusionError::Internal(
                    "Single relation join_set should have one element".to_string(),
                )
            })?;
            if let Some(relation) = self.graph.get_relation(relation_id) {
                relation.initial_cardinality
            } else {
                1.0
            }
        } else {
            // Multi-relation: Use numerator/denominator formula
            self.estimate_multi_relation_cardinality(join_set)
        };

        self.cardinality_cache.insert(join_set, estimated_card);
        Ok(estimated_card)
    }

    /// Estimate cardinality for multi-relation joins using numerator/denominator formula.
    fn estimate_multi_relation_cardinality(&self, join_set: JoinSet) -> f64 {
        // Numerator: Product of all relation initial cardinalities
        let numerator = join_set
            .iter()
            .map(|id| {
                self.graph
                    .get_relation(id)
                    .map(|r| r.initial_cardinality)
                    .unwrap_or(1.0)
            })
            .product::<f64>();

        // Denominator: Find all JoinEdges completely contained in join_set
        let mut denominator = 1.0;
        let contained_edges = self.get_edges_contained_in_set(join_set);

        for index in contained_edges {
            // For each edge, find TDom of its join keys
            let tdom = self.get_tdom_for_edge(index);
            if tdom > 1.0 {
                denominator *= tdom;
            }
        }

        numerator / denominator
    }

    /// Get the indices of all edges that are completely contained within the given join_set.
    pub fn get_edges_contained_in_set(&self, join_set: JoinSet) -> Vec<usize> {
        self.graph
            .edges
            .iter()
            .enumerate()
            .filter(|(_, edge)| edge.join_set.is_subset(&join_set))
            .map(|(index, _)| index)
            .collect()
    }

    /// Get a domain cardinality (TDom) for the join edge at `index` of the graph's edges.
    ///
    /// For multi-column equi-joins (e.g. `(a.x = b.x) AND (a.y = b.y)`), we combine
    /// all involved equivalence sets to avoid underestimating join selectivity by
    /// accidentally using only one of the keys.
    ///
    /// We cap the combined domain by the rows of the side whose combinations the join matches
    /// (see [`Self::edge_key_rows`]): a composite key holds no more distinct values than its
    /// relations have rows.
    fn get_tdom_for_edge(&self, index: usize) -> f64 {
        let Some(edge) = self.graph.edges.get(index) else {
            return 1.0;
        };
        // TDom only makes sense for equi-join keys. If this edge has no equi-join pairs, do not
        // invent a domain from relation cardinalities; treat it as "unknown / not applicable".
        if edge.equi_pairs.is_empty() {
            return 1.0;
        }

        // Gather all equivalence sets referenced by this edge's equi-join pairs.
        let mut used_equiv_sets: HashSet<usize> = HashSet::new();
        for (left_col, right_col) in &edge.equi_pairs {
            if let Some(idx) = self.column_to_equiv_set.get(left_col) {
                used_equiv_sets.insert(*idx);
            }
            if let Some(idx) = self.column_to_equiv_set.get(right_col) {
                used_equiv_sets.insert(*idx);
            }
        }

        // Base fallback: smallest relation cardinality in the edge.
        let min_base_card = edge
            .join_set
            .iter()
            .map(|id| {
                self.graph
                    .get_relation(id)
                    .map(|r| r.base_cardinality)
                    .unwrap_or(1.0)
            })
            .fold(f64::INFINITY, f64::min)
            .max(1.0);

        // Defensive fallback: should not happen when equi_pairs is non-empty, but avoid returning
        // an overly-large domain that would make the join appear unrealistically selective.
        if used_equiv_sets.is_empty() {
            return min_base_card;
        }

        // Multiply the domains of each distinct equivalence set used by this edge.
        // This assumes key components are roughly independent; correlated multi-column keys can
        // make this overestimate selectivity. The cap by `min_base_card` below keeps it bounded.
        let mut tdom_product = 1.0;
        let mut tdom_max: f64 = 1.0;
        for idx in used_equiv_sets {
            let tdom = self
                .equivalence_sets
                .get(idx)
                .map(|s| s.t_dom_count)
                .unwrap_or(1.0)
                .max(1.0);
            tdom_product *= tdom;
            tdom_max = tdom_max.max(tdom);
        }

        // A side's keys take at most as many combinations as its relations have rows, and the
        // join matches those of the side that holds the other's; the keys together take at least
        // the values of any one of them.
        let key_rows = self
            .edge_key_rows
            .get(index)
            .copied()
            .unwrap_or(min_base_card);
        tdom_product.min(key_rows.max(tdom_max)).max(1.0)
    }

    /// Estimate join cardinality for a specific split: what [`Self::set_cardinality`] gives the
    /// union of two sets whose rows are `left_card` and `right_card`.
    #[cfg(test)]
    pub fn estimate_join_cardinality(
        &self,
        left_card: f64,
        right_card: f64,
        connecting_edge_indices: &[usize],
    ) -> f64 {
        let selectivity = connecting_edge_indices
            .iter()
            .map(|&index| self.edge_selectivity(index))
            .product::<f64>();
        left_card * right_card * selectivity
    }

    /// What joining on edge `index` keeps of the product of its sides.
    pub fn edge_selectivity(&self, index: usize) -> f64 {
        self.edge_selectivity.get(index).copied().unwrap_or(1.0)
    }

    /// The rows of `set` joined: its relations' rows and the selectivity of every edge within
    /// it, as joining its pairs in any order estimates them.
    ///
    /// The equalities of one equivalence set join the relations they hold equal once: an edge
    /// whose equalities join relations that the set's other edges already hold equal on the same
    /// keys is implied by them, as `a.k = c.k` is by `a.k = b.k` and `b.k = c.k`, and keeps
    /// only its residual filter; one of whose keys only some are so held keeps the selectivity of
    /// the others. Counting it too divides the rows by the keys' domain once more, so that several
    /// large relations joined on one key estimate at a handful of rows. The least selective edges
    /// join first, so that the estimate does not depend on which of the equalities the query
    /// states (Swami and Schiefer, "On the estimation of join result sizes", EDBT 1994: of a
    /// key's `n` relations, `n - 1` joins count).
    ///
    /// Edges on several keys join before those on fewer: their domain is that of the keys'
    /// combinations, which can be far smaller than the product of the keys' domains, as a foreign
    /// key of two columns matches one row of its table. Equalities on one key each, implied
    /// through other relations, would otherwise close both keys first and leave that bound unused:
    /// lineitem and partsupp, each joined to part and to supplier, would join on part and
    /// supplier independently rather than on the partsupp rows they share.
    pub fn set_cardinality(&self, set: JoinSet) -> f64 {
        let rows = set
            .iter()
            .map(|id| {
                self.graph
                    .get_relation(id)
                    .map_or(1.0, |relation| relation.initial_cardinality)
            })
            .product::<f64>();
        let mut joined = JoinedClasses::default();
        self.edge_order
            .iter()
            .copied()
            .filter(|&index| self.graph.edges[index].join_set.is_subset(&set))
            .fold(rows, |rows, index| {
                let pairs = &self.edge_classes[index];
                let implied = joined.implied(pairs);
                joined.join(pairs);
                rows * self.selectivity_beyond(index, &implied)
            })
    }

    /// What joining on edge `index` keeps of the product of its sides once the equalities of the
    /// equivalence sets `implied` hold already: its selectivity without theirs, the inverse of
    /// their domains, and no more than its residual filter keeps. An edge of two keys, of which
    /// the relations it joins are equal on one through others, joins on the other only: `a` and
    /// `b` on `(k1, k2)` join on `k2` alone once `c` holds both to the same `k1`.
    fn selectivity_beyond(&self, index: usize, implied: &[usize]) -> f64 {
        let selectivity = self.edge_selectivity(index);
        if implied.is_empty() {
            return selectivity;
        }
        let domains = implied
            .iter()
            .map(|&class| {
                self.equivalence_sets
                    .get(class)
                    .map_or(1.0, |set| set.t_dom_count.max(1.0))
            })
            .product::<f64>();
        (selectivity * domains).min(self.residual_selectivity(index))
    }

    /// What the conditions of edge `index` beyond its equalities keep.
    fn residual_selectivity(&self, index: usize) -> f64 {
        let edge = &self.graph.edges[index];
        if !edge.equi_pairs.is_empty() && self.has_non_equi_filter(edge) {
            RESIDUAL_SELECTIVITY
        } else {
            1.0
        }
    }

    fn compute_edge_selectivity(&self, index: usize) -> f64 {
        let edge = &self.graph.edges[index];
        let mut selectivity = 1.0;
        // Equi-join selectivity: as the session's statistics estimate a join of the same keys,
        // keeping at least a row, as PostgreSQL clamps a join's rows; and else TDom-based.
        if let Some(session) = edge.session_selectivity {
            let rows = edge
                .join_set
                .iter()
                .filter_map(|id| self.graph.get_relation(id))
                .map(|relation| relation.initial_cardinality.max(1.0))
                .product::<f64>();
            selectivity *= session.max(1.0 / rows);
        } else if !edge.equi_pairs.is_empty() {
            let tdom = self.get_tdom_for_edge(index);
            if tdom > 1.0 {
                selectivity *= 1.0 / tdom;
            } else {
                // Unknown TDom for equi-joins: use a conservative heuristic (still selective).
                selectivity *= HEURISTIC_FILTER_SELECTIVITY;
            }
        } else {
            // Theta join (no equi keys): assume *not selective* to avoid underestimating output.
            selectivity *= HEURISTIC_THETA_JOIN_SELECTIVITY;
        }

        // Non-equi residual predicates: do NOT apply an extra aggressive heuristic here.
        // A fixed 0.1 factor can severely under-estimate output and cause greedy ordering
        // to pick NLJ-like joins too early (`... filter=... != ...`).
        if self.has_non_equi_filter(edge) && !edge.equi_pairs.is_empty() {
            // Keep the original heuristic only when we already have equi-keys, and treat the
            // residual as a mild additional filter.
            selectivity *= RESIDUAL_SELECTIVITY;
        }
        selectivity
    }

    /// Whether an edge contains non-equi filter conditions.
    fn has_non_equi_filter(&self, edge: &JoinEdge) -> bool {
        edge_has_residual_filter(edge)
    }
}

/// Whether `edge` has conditions beyond its equi-join pairs: a simple heuristic, which assumes
/// so if its filter has more conjuncts than pairs.
pub(crate) fn edge_has_residual_filter(edge: &JoinEdge) -> bool {
    // Recursively count the number of base conditions in the expression
    fn count_conditions(expr: &Arc<dyn datafusion::physical_expr::PhysicalExpr>) -> usize {
        if let Some(binary_expr) = expr.downcast_ref::<BinaryExpr>()
            && binary_expr.op() == &Operator::And
        {
            return count_conditions(binary_expr.left()) + count_conditions(binary_expr.right());
        }
        1 // Not an AND, count as one condition
    }

    let condition_count = count_conditions(&edge.filter);
    condition_count > edge.equi_pairs.len()
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::common::stats::Precision;
    use datafusion::common::{ScalarValue, Statistics};
    use datafusion::logical_expr::{JoinType, Operator};
    use datafusion::physical_expr::PhysicalExpr;
    use datafusion::physical_expr::expressions::{BinaryExpr, Column, Literal};
    use datafusion::physical_plan::empty::EmptyExec;

    use super::*;
    use crate::join_reorder::graph::{QueryGraph, RelationNode};

    fn create_test_graph() -> QueryGraph {
        let mut graph = QueryGraph::new();

        let schema = Arc::new(Schema::new(vec![Field::new(
            "col1",
            DataType::Int32,
            false,
        )]));

        let plan1 = Arc::new(EmptyExec::new(schema.clone()));
        let relation1 =
            RelationNode::new(plan1, 0, 1000.0, 1000.0, Statistics::new_unknown(&schema));
        graph.add_relation(relation1);

        let plan2 = Arc::new(EmptyExec::new(schema.clone()));
        let relation2 =
            RelationNode::new(plan2, 1, 2000.0, 2000.0, Statistics::new_unknown(&schema));
        graph.add_relation(relation2);

        graph
    }

    #[test]
    fn test_theta_join_is_not_treated_as_highly_selective() -> Result<()> {
        // Two relations with large initial cardinalities.
        let mut graph = QueryGraph::new();
        let schema = Arc::new(Schema::new(vec![Field::new(
            "col1",
            DataType::Int32,
            false,
        )]));

        let stats = Statistics::new_unknown(schema.as_ref());
        graph.add_relation(RelationNode::new(
            Arc::new(EmptyExec::new(schema.clone())),
            0,
            1_000_000.0,
            1_000_000.0,
            stats.clone(),
        ));
        graph.add_relation(RelationNode::new(
            Arc::new(EmptyExec::new(schema.clone())),
            1,
            1_000_000.0,
            1_000_000.0,
            stats,
        ));

        // A theta predicate with no equi-join pairs.
        let l: Arc<dyn PhysicalExpr> = Arc::new(Column::new("R0.C0", 0));
        let r: Arc<dyn PhysicalExpr> = Arc::new(Literal::new(ScalarValue::Int32(Some(1))));
        let pred: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(l, Operator::Gt, r));

        graph.add_edge(JoinEdge::new(
            JoinSet::new_singleton(0)?,
            JoinSet::new_singleton(1)?,
            pred,
            JoinType::Inner,
            vec![],
        ))?;

        let estimator = CardinalityEstimator::new(graph);
        let out = estimator.estimate_join_cardinality(1_000_000.0, 1_000_000.0, &[0]);

        // For theta joins, we should not estimate an unrealistically tiny output.
        // A safe lower bound is that it's at least 1% of the cross product.
        assert!(out >= 1_000_000.0 * 1_000_000.0 * 0.01, "out={out}");
        Ok(())
    }

    #[test]
    fn test_cardinality_estimator_creation() {
        let graph = create_test_graph();
        let estimator = CardinalityEstimator::new(graph);
        assert_eq!(estimator.equivalence_sets.len(), 0); // No edges means no equivalence sets
    }

    #[test]
    fn test_single_relation_cardinality() {
        let graph = create_test_graph();
        let mut estimator = CardinalityEstimator::new(graph);

        let single_set = JoinSet::new_singleton(0).unwrap();
        let cardinality = match estimator.estimate_cardinality(single_set) {
            Ok(card) => card,
            Err(_) => unreachable!("estimate_cardinality should succeed in test"),
        };
        assert_eq!(cardinality, 1000.0);
    }

    #[test]
    fn test_equivalence_set() {
        let mut equiv_set = EquivalenceSet::new();
        equiv_set.add_column(StableColumn {
            relation_id: 0,
            column_index: 1,
            name: "col1".to_string(),
        });
        equiv_set.add_column(StableColumn {
            relation_id: 1,
            column_index: 2,
            name: "col2".to_string(),
        });
        equiv_set.set_t_dom_count(500.0);

        // Test that the equivalence set contains the expected columns
        assert!(equiv_set.contains(&StableColumn {
            relation_id: 0,
            column_index: 1,
            name: "col1".to_string(),
        }));
        assert!(equiv_set.contains(&StableColumn {
            relation_id: 1,
            column_index: 2,
            name: "col2".to_string(),
        }));
        assert_eq!(equiv_set.t_dom_count, 500.0);
    }

    #[test]
    fn test_has_non_equi_filter() {
        use datafusion::logical_expr::{JoinType, Operator};
        use datafusion::physical_expr::PhysicalExpr;
        use datafusion::physical_expr::expressions::{BinaryExpr, Column};

        use crate::join_reorder::graph::JoinEdge;

        let graph = create_test_graph();
        let estimator = CardinalityEstimator::new(graph);

        // Create a simple equi-join edge (id = id)
        let left_col = Arc::new(Column::new("id", 0)) as Arc<dyn PhysicalExpr>;
        let right_col = Arc::new(Column::new("id", 0)) as Arc<dyn PhysicalExpr>;
        let equi_condition =
            Arc::new(BinaryExpr::new(left_col, Operator::Eq, right_col)) as Arc<dyn PhysicalExpr>;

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

        let equi_edge = JoinEdge::new(
            JoinSet::new_singleton(0).unwrap(),
            JoinSet::new_singleton(1).unwrap(),
            equi_condition,
            JoinType::Inner,
            equi_pairs.clone(),
        );

        // This should not have non-equi filters
        assert!(!estimator.has_non_equi_filter(&equi_edge));

        // Create a combined edge with both equi and non-equi conditions
        let name_col = Arc::new(Column::new("name", 1)) as Arc<dyn PhysicalExpr>;
        let literal_expr = Arc::new(datafusion::physical_expr::expressions::Literal::new(
            datafusion::common::ScalarValue::Utf8(Some("test".to_string())),
        )) as Arc<dyn PhysicalExpr>;
        let non_equi_condition = Arc::new(BinaryExpr::new(name_col, Operator::NotEq, literal_expr))
            as Arc<dyn PhysicalExpr>;

        let combined_condition = Arc::new(BinaryExpr::new(
            equi_edge.filter.clone(),
            Operator::And,
            non_equi_condition,
        )) as Arc<dyn PhysicalExpr>;

        let combined_edge = JoinEdge::new(
            JoinSet::new_singleton(0).unwrap(),
            JoinSet::new_singleton(1).unwrap(),
            combined_condition,
            JoinType::Inner,
            equi_pairs,
        );

        // This should have non-equi filters
        assert!(estimator.has_non_equi_filter(&combined_edge));
    }

    #[test]
    fn test_get_edges_contained_in_set_direction() {
        use std::sync::Arc;

        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::common::Statistics;
        use datafusion::logical_expr::JoinType;
        use datafusion::physical_expr::PhysicalExpr;
        use datafusion::physical_expr::expressions::{BinaryExpr, Column};
        use datafusion::physical_plan::empty::EmptyExec;

        let mut graph: QueryGraph = QueryGraph::new();
        let schema: Arc<Schema> =
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));

        // 3 relations: R0, R1, R2
        for (id, rows) in [(0, 1000.0), (1, 2000.0), (2, 3000.0)] {
            let plan: Arc<EmptyExec> = Arc::new(EmptyExec::new(schema.clone()));
            let rel: RelationNode =
                RelationNode::new(plan, id, rows, rows, Statistics::new_unknown(&schema));
            graph.add_relation(rel);
        }

        let equi_join = || {
            let l: Arc<dyn PhysicalExpr> = Arc::new(Column::new("id", 0));
            let r: Arc<dyn PhysicalExpr> = Arc::new(Column::new("id", 0));
            Arc::new(BinaryExpr::new(l, Operator::Eq, r)) as Arc<dyn PhysicalExpr>
        };

        // Edge R0 and R1
        let edge01: JoinEdge = JoinEdge::new(
            JoinSet::new_singleton(0).unwrap(),
            JoinSet::new_singleton(1).unwrap(),
            equi_join(),
            JoinType::Inner,
            vec![(
                StableColumn {
                    relation_id: 0,
                    column_index: 0,
                    name: "id".into(),
                },
                StableColumn {
                    relation_id: 1,
                    column_index: 0,
                    name: "id".into(),
                },
            )],
        );
        let _ = graph.add_edge(edge01);

        // Edge R1 and R2
        let edge12: JoinEdge = JoinEdge::new(
            JoinSet::new_singleton(1).unwrap(),
            JoinSet::new_singleton(2).unwrap(),
            equi_join(),
            JoinType::Inner,
            vec![(
                StableColumn {
                    relation_id: 1,
                    column_index: 0,
                    name: "id".into(),
                },
                StableColumn {
                    relation_id: 2,
                    column_index: 0,
                    name: "id".into(),
                },
            )],
        );
        let _ = graph.add_edge(edge12);

        let estimator: CardinalityEstimator = CardinalityEstimator::new(graph);

        // {0,1}: edge 0-1
        let s01: JoinSet = JoinSet::new_singleton(0)
            .unwrap()
            .union(&JoinSet::new_singleton(1).unwrap());
        assert_eq!(estimator.get_edges_contained_in_set(s01).len(), 1);

        // {0,1,2}: both edges
        let s012: JoinSet = JoinSet::from_iter([0, 1, 2]).unwrap();
        assert_eq!(estimator.get_edges_contained_in_set(s012).len(), 2);

        // {0,2}: none
        let s02: JoinSet = JoinSet::new_singleton(0)
            .unwrap()
            .union(&JoinSet::new_singleton(2).unwrap());
        assert_eq!(estimator.get_edges_contained_in_set(s02).len(), 0);
    }

    #[test]
    fn test_tdom_prefers_distinct_stats_over_missing_cols() -> Result<()> {
        use datafusion::logical_expr::JoinType;
        use datafusion::physical_expr::PhysicalExpr;
        use datafusion::physical_expr::expressions::{BinaryExpr, Column};

        let mut graph = QueryGraph::new();
        let schema: Arc<Schema> =
            Arc::new(Schema::new(vec![Field::new("k", DataType::Int32, false)]));

        // R0 has distinct stats on join key (k): 10
        let plan0 = Arc::new(EmptyExec::new(schema.clone()));
        let mut stats0 = Statistics::new_unknown(&schema);
        stats0.column_statistics[0].distinct_count = Precision::Exact(10);
        graph.add_relation(RelationNode::new(plan0, 0, 1000.0, 1000.0, stats0));

        // R1 has no distinct stats on join key (k)
        let plan1 = Arc::new(EmptyExec::new(schema.clone()));
        let stats1 = Statistics::new_unknown(&schema);
        graph.add_relation(RelationNode::new(plan1, 1, 2000.0, 2000.0, stats1));

        // Edge R0.k = R1.k
        let l: Arc<dyn PhysicalExpr> = Arc::new(Column::new("k", 0));
        let r: Arc<dyn PhysicalExpr> = Arc::new(Column::new("k", 0));
        let filter = Arc::new(BinaryExpr::new(l, Operator::Eq, r)) as Arc<dyn PhysicalExpr>;
        let edge = JoinEdge::new(
            JoinSet::new_singleton(0)?,
            JoinSet::new_singleton(1)?,
            filter,
            JoinType::Inner,
            vec![(
                StableColumn {
                    relation_id: 0,
                    column_index: 0,
                    name: "k0".into(),
                },
                StableColumn {
                    relation_id: 1,
                    column_index: 0,
                    name: "k1".into(),
                },
            )],
        );
        graph.add_edge(edge)?;

        let estimator = CardinalityEstimator::new(graph);
        let s01 = JoinSet::from_iter([0, 1])?;
        let edges = estimator.get_edges_contained_in_set(s01);
        assert_eq!(edges.len(), 1);

        // TDom should be the known distinct-count (10), not inflated to a table cardinality.
        assert!((estimator.get_tdom_for_edge(edges[0]) - 10.0).abs() < 1e-9);
        Ok(())
    }

    #[test]
    fn test_tdom_cap_uses_base_cardinality_for_filtered_dimension() -> Result<()> {
        use datafusion::logical_expr::JoinType;
        use datafusion::physical_expr::PhysicalExpr;
        use datafusion::physical_expr::expressions::{BinaryExpr, Column};

        let mut graph = QueryGraph::new();
        let schema: Arc<Schema> =
            Arc::new(Schema::new(vec![Field::new("k", DataType::Int32, false)]));

        // Simulate a filtered dimension table:
        // - base rows = 2,000,000
        // - post-filter rows = 400,000
        // - join-key distincts still reflect base-domain scale
        let mut dim_stats = Statistics::new_unknown(&schema);
        dim_stats.column_statistics[0].distinct_count = Precision::Exact(2_000_000);
        graph.add_relation(RelationNode::new(
            Arc::new(EmptyExec::new(schema.clone())),
            0,
            400_000.0,
            2_000_000.0,
            dim_stats,
        ));

        // Fact table with large cardinality.
        graph.add_relation(RelationNode::new(
            Arc::new(EmptyExec::new(schema.clone())),
            1,
            60_000_000.0,
            60_000_000.0,
            Statistics::new_unknown(&schema),
        ));

        let l: Arc<dyn PhysicalExpr> = Arc::new(Column::new("k", 0));
        let r: Arc<dyn PhysicalExpr> = Arc::new(Column::new("k", 0));
        let filter = Arc::new(BinaryExpr::new(l, Operator::Eq, r)) as Arc<dyn PhysicalExpr>;
        graph.add_edge(JoinEdge::new(
            JoinSet::new_singleton(0)?,
            JoinSet::new_singleton(1)?,
            filter,
            JoinType::Inner,
            vec![(
                StableColumn {
                    relation_id: 0,
                    column_index: 0,
                    name: "k0".into(),
                },
                StableColumn {
                    relation_id: 1,
                    column_index: 0,
                    name: "k1".into(),
                },
            )],
        ))?;

        let estimator = CardinalityEstimator::new(graph);
        let s01 = JoinSet::from_iter([0, 1])?;
        let edges = estimator.get_edges_contained_in_set(s01);
        assert_eq!(edges.len(), 1);

        // Cap by base cardinality (2M), not post-filter cardinality (400k).
        assert!((estimator.get_tdom_for_edge(edges[0]) - 2_000_000.0).abs() < 1e-9);

        // This preserves the dimension-side filtering benefit in join output estimation.
        let join_card = estimator.estimate_join_cardinality(400_000.0, 60_000_000.0, &[0]);
        assert!((join_card - 12_000_000.0).abs() < 1e-6);

        Ok(())
    }

    #[test]
    fn a_relation_of_few_rows_does_not_shrink_the_domain() -> Result<()> {
        use datafusion::logical_expr::JoinType;
        use datafusion::physical_expr::PhysicalExpr;
        use datafusion::physical_expr::expressions::{BinaryExpr, Column};

        // Seven dates, whose key's statistics count all 73,049 of the table, and 144,000,000
        // sales of 1,823 of them.
        let mut graph = QueryGraph::new();
        let schema: Arc<Schema> =
            Arc::new(Schema::new(vec![Field::new("k", DataType::Int32, false)]));
        for (id, rows, distinct) in [(0, 7.0, 73_049), (1, 144_000_000.0, 1_823)] {
            let mut stats = Statistics::new_unknown(&schema);
            stats.column_statistics[0].distinct_count = Precision::Inexact(distinct);
            graph.add_relation(RelationNode::new(
                Arc::new(EmptyExec::new(schema.clone())),
                id,
                rows,
                rows,
                stats,
            ));
        }
        let column = |relation_id: usize| StableColumn {
            relation_id,
            column_index: 0,
            name: format!("k{relation_id}"),
        };
        let key: Arc<dyn PhysicalExpr> = Arc::new(Column::new("k", 0));
        graph.add_edge(JoinEdge::new(
            JoinSet::new_singleton(0)?,
            JoinSet::new_singleton(1)?,
            Arc::new(BinaryExpr::new(Arc::clone(&key), Operator::Eq, key)),
            JoinType::Inner,
            vec![(column(0), column(1))],
        ))?;
        let estimator = CardinalityEstimator::new(graph);
        // The dates hold at most 7 values; the sales hold 1,823, each matched by 1/1,823 of them.
        assert!(close(estimator.get_tdom_for_edge(0), 1_823.0));
        assert!(close(
            estimator.set_cardinality(JoinSet::from_iter([0, 1])?),
            7.0 * 144_000_000.0 / 1_823.0
        ));
        Ok(())
    }

    /// A graph of relations with `rows` rows each and no statistics, and edges joining
    /// `(left, right, key, residual)`: column `key` of each, also comparing the two with `<` if
    /// `residual`.
    fn keyed_graph(rows: &[f64], edges: &[(usize, usize, usize, bool)]) -> Result<QueryGraph> {
        use datafusion::physical_expr::PhysicalExpr;
        use datafusion::physical_expr::expressions::{BinaryExpr, Column};

        let schema: Arc<Schema> = Arc::new(Schema::new(vec![
            Field::new("k0", DataType::Int32, false),
            Field::new("k1", DataType::Int32, false),
        ]));
        let mut graph = QueryGraph::new();
        for (id, rows) in rows.iter().enumerate() {
            graph.add_relation(RelationNode::new(
                Arc::new(EmptyExec::new(schema.clone())),
                id,
                *rows,
                *rows,
                Statistics::new_unknown(&schema),
            ));
        }
        for &(left, right, key, residual) in edges {
            let column = |relation: usize| StableColumn {
                relation_id: relation,
                column_index: key,
                name: format!("R{relation}.C{key}"),
            };
            let expr = |name: &str| -> Arc<dyn PhysicalExpr> { Arc::new(Column::new(name, key)) };
            let mut filter: Arc<dyn PhysicalExpr> =
                Arc::new(BinaryExpr::new(expr("l"), Operator::Eq, expr("r")));
            if residual {
                let lower = Arc::new(BinaryExpr::new(expr("l"), Operator::Lt, expr("r")));
                filter = Arc::new(BinaryExpr::new(filter, Operator::And, lower));
            }
            graph.add_edge(JoinEdge::new(
                JoinSet::new_singleton(left)?,
                JoinSet::new_singleton(right)?,
                filter,
                JoinType::Inner,
                vec![(column(left), column(right))],
            ))?;
        }
        Ok(graph)
    }

    #[test]
    fn a_multi_key_edge_matches_the_combinations_of_the_side_holding_the_others() -> Result<()> {
        use crate::statistics::tests::table;

        // 1000 sales lines of 200 tickets and 50 items; 100 returns of lines of 80 of the tickets.
        let mut graph = QueryGraph::new();
        for (id, (plan, rows)) in [
            (table("ss", 1000, &[200, 50]), 1000.0),
            (table("sr", 100, &[80, 50]), 100.0),
        ]
        .into_iter()
        .enumerate()
        {
            let statistics = Statistics::new_unknown(&plan.schema());
            graph.add_relation(RelationNode::new(plan, id, rows, rows, statistics));
        }
        let column = |relation_id: usize, column_index: usize| StableColumn {
            relation_id,
            column_index,
            name: format!("R{relation_id}.C{column_index}"),
        };
        let expr = |name: &str, index: usize| -> Arc<dyn PhysicalExpr> {
            Arc::new(Column::new(name, index))
        };
        let equal = |index: usize| -> Arc<dyn PhysicalExpr> {
            Arc::new(BinaryExpr::new(
                expr("r", index),
                Operator::Eq,
                expr("s", index),
            ))
        };
        // The returns' keys stated first: the edge's sides are its endpoints'.
        graph.add_edge(JoinEdge::new(
            JoinSet::new_singleton(0)?,
            JoinSet::new_singleton(1)?,
            Arc::new(BinaryExpr::new(equal(0), Operator::And, equal(1))),
            JoinType::Inner,
            vec![(column(1, 0), column(0, 0)), (column(1, 1), column(0, 1))],
        ))?;
        let estimator = CardinalityEstimator::new(graph);
        // Each return matches the line it returns.
        assert!(close(estimator.get_tdom_for_edge(0), 1000.0));
        assert!(close(
            estimator.set_cardinality(JoinSet::from_iter([0, 1])?),
            100.0
        ));
        Ok(())
    }

    #[test]
    fn a_count_of_the_combinations_of_the_side_held_does_not_bound_the_holding_side() -> Result<()>
    {
        use crate::statistics::column_groups::plan_tests::scan;

        // 1000 sales lines of 200 tickets, 50 items and 30 customers; 100 returns of lines of 80
        // of the tickets, whose statistics count their 100 combinations of the three.
        let mut graph = QueryGraph::new();
        for (id, (plan, rows)) in [
            (scan("ss", 1000, &[200, 50, 30], None), 1000.0),
            (
                scan("sr", 100, &[80, 50, 30], Some(vec![(&[0, 1, 2], 100)])),
                100.0,
            ),
        ]
        .into_iter()
        .enumerate()
        {
            let statistics = Statistics::new_unknown(&plan.schema());
            graph.add_relation(RelationNode::new(plan, id, rows, rows, statistics));
        }
        let column = |relation_id: usize, column_index: usize| StableColumn {
            relation_id,
            column_index,
            name: format!("R{relation_id}.C{column_index}"),
        };
        let equal = |index: usize| -> Arc<dyn PhysicalExpr> {
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("r", index)),
                Operator::Eq,
                Arc::new(Column::new("s", index)),
            ))
        };
        graph.add_edge(JoinEdge::new(
            JoinSet::new_singleton(0)?,
            JoinSet::new_singleton(1)?,
            Arc::new(BinaryExpr::new(
                Arc::new(BinaryExpr::new(equal(0), Operator::And, equal(1))),
                Operator::And,
                equal(2),
            )),
            JoinType::Inner,
            (0..3)
                .map(|index| (column(0, index), column(1, index)))
                .collect(),
        ))?;
        let estimator = CardinalityEstimator::new(graph);
        // The returns' combinations lie among the sales' 1000, and each return matches its line.
        assert!(close(estimator.get_tdom_for_edge(0), 1000.0));
        assert!(close(
            estimator.set_cardinality(JoinSet::from_iter([0, 1])?),
            100.0
        ));
        Ok(())
    }

    fn close(a: f64, b: f64) -> bool {
        (a - b).abs() <= 1e-9 * a.abs().max(b.abs()).max(1.0)
    }

    #[test]
    fn three_relations_equal_on_one_key_join_on_it_twice() -> Result<()> {
        // R0.k = R1.k, R1.k = R2.k and the implied R0.k = R2.k: one key, whose domain is the
        // smallest relation's 1,000 rows.
        let graph = keyed_graph(
            &[1_000.0, 2_000.0, 3_000.0],
            &[(0, 1, 0, false), (1, 2, 0, false), (0, 2, 0, false)],
        )?;
        let estimator = CardinalityEstimator::new(graph);
        let all = JoinSet::from_iter([0, 1, 2])?;
        assert!(close(
            estimator.set_cardinality(all),
            1_000.0 * 2_000.0 * 3_000.0 / (1_000.0 * 1_000.0)
        ));
        // A pair joins on its one edge.
        let pair = JoinSet::from_iter([0, 2])?;
        assert!(close(
            estimator.set_cardinality(pair),
            1_000.0 * 3_000.0 / 1_000.0
        ));
        Ok(())
    }

    #[test]
    fn the_estimate_does_not_depend_on_which_equalities_are_stated() -> Result<()> {
        let rows = [1_000.0, 2_000.0, 3_000.0];
        let all = JoinSet::from_iter([0, 1, 2])?;
        let estimates = [
            vec![(0, 1, 0, false), (1, 2, 0, false)],
            vec![(0, 1, 0, false), (0, 2, 0, false)],
            vec![(0, 2, 0, false), (1, 2, 0, false)],
            vec![(0, 1, 0, false), (1, 2, 0, false), (0, 2, 0, false)],
        ]
        .iter()
        .map(|edges| {
            keyed_graph(&rows, edges).map(|g| CardinalityEstimator::new(g).set_cardinality(all))
        })
        .collect::<Result<Vec<_>>>()?;
        assert!(estimates.iter().all(|e| close(*e, estimates[0])));
        Ok(())
    }

    #[test]
    fn an_edge_of_two_keys_joins_on_the_one_not_yet_held() -> Result<()> {
        use datafusion::physical_expr::PhysicalExpr;
        use datafusion::physical_expr::expressions::{BinaryExpr, Column};

        // Part (0), lineitem (1) and partsupp (2): part joins each on the part key
        // (key 0), and lineitem joins partsupp on the part and the supplier keys (keys 0 and 1).
        let mut graph = keyed_graph(
            &[1_000.0, 6_000.0, 4_000.0],
            &[(0, 1, 0, false), (0, 2, 0, false)],
        )?;
        let column = |relation: usize, key: usize| StableColumn {
            relation_id: relation,
            column_index: key,
            name: format!("R{relation}.C{key}"),
        };
        let eq = |key: usize| -> Arc<dyn PhysicalExpr> {
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("l", key)),
                Operator::Eq,
                Arc::new(Column::new("r", key)),
            ))
        };
        graph.add_edge(JoinEdge::new(
            JoinSet::new_singleton(1)?,
            JoinSet::new_singleton(2)?,
            Arc::new(BinaryExpr::new(eq(0), Operator::And, eq(1))),
            JoinType::Inner,
            vec![(column(1, 0), column(2, 0)), (column(1, 1), column(2, 1))],
        ))?;
        let estimator = CardinalityEstimator::new(graph);
        // Each lineitem has one partsupp of its part and supplier: the pair is lineitem's rows.
        let pair = JoinSet::from_iter([1, 2])?;
        assert!(close(estimator.set_cardinality(pair), 6_000.0));
        // Part holds lineitem and partsupp to one part already: the edge between them joins on the
        // supplier only, and each lineitem still has its one part.
        let all = JoinSet::from_iter([0, 1, 2])?;
        assert!(close(estimator.set_cardinality(all), 6_000.0));
        Ok(())
    }

    #[test]
    fn an_edge_of_two_keys_counts_before_the_equalities_it_implies() -> Result<()> {
        use datafusion::physical_expr::PhysicalExpr;
        use datafusion::physical_expr::expressions::{BinaryExpr, Column};

        // Part (0), supplier (1), lineitem (2) and partsupp (3): part joins lineitem and partsupp
        // on the part key (key 0), supplier joins both on the supplier key (key 1), and lineitem
        // joins partsupp on both keys, whose combinations are the 800 partsupp rows rather than
        // the 200 parts times the 10 suppliers.
        let mut graph = keyed_graph(
            &[200.0, 10.0, 6_000.0, 800.0],
            &[
                (0, 2, 0, false),
                (1, 2, 1, false),
                (0, 3, 0, false),
                (1, 3, 1, false),
            ],
        )?;
        let column = |relation: usize, key: usize| StableColumn {
            relation_id: relation,
            column_index: key,
            name: format!("R{relation}.C{key}"),
        };
        let eq = |key: usize| -> Arc<dyn PhysicalExpr> {
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("l", key)),
                Operator::Eq,
                Arc::new(Column::new("r", key)),
            ))
        };
        graph.add_edge(JoinEdge::new(
            JoinSet::new_singleton(2)?,
            JoinSet::new_singleton(3)?,
            Arc::new(BinaryExpr::new(eq(0), Operator::And, eq(1))),
            JoinType::Inner,
            vec![(column(2, 0), column(3, 0)), (column(2, 1), column(3, 1))],
        ))?;
        let estimator = CardinalityEstimator::new(graph);
        // Each lineitem has one part, one supplier and one partsupp row of both.
        let all = JoinSet::from_iter([0, 1, 2, 3])?;
        assert!(close(estimator.set_cardinality(all), 6_000.0));
        Ok(())
    }

    #[test]
    fn equalities_on_different_keys_each_count() -> Result<()> {
        // R0 and R1 on key 0, R1 and R2 on key 1: nothing implied.
        let graph = keyed_graph(
            &[1_000.0, 2_000.0, 3_000.0],
            &[(0, 1, 0, false), (1, 2, 1, false)],
        )?;
        let estimator = CardinalityEstimator::new(graph);
        let all = JoinSet::from_iter([0, 1, 2])?;
        let expected = 1_000.0
            * 2_000.0
            * 3_000.0
            * estimator.edge_selectivity(0)
            * estimator.edge_selectivity(1);
        assert!(close(estimator.set_cardinality(all), expected));
        Ok(())
    }

    #[test]
    fn an_implied_equality_keeps_its_residual_filter() -> Result<()> {
        // The implied edge R0.k = R2.k also compares the two with `<`.
        let graph = keyed_graph(
            &[1_000.0, 2_000.0, 3_000.0],
            &[(0, 1, 0, false), (1, 2, 0, false), (0, 2, 0, true)],
        )?;
        let estimator = CardinalityEstimator::new(graph);
        let all = JoinSet::from_iter([0, 1, 2])?;
        // The residual edge is the most selective and joins last: only its filter counts.
        assert!(close(
            estimator.set_cardinality(all),
            1_000.0 * 2_000.0 * 3_000.0 / (1_000.0 * 1_000.0) * RESIDUAL_SELECTIVITY
        ));
        Ok(())
    }

    #[test]
    fn test_tdom_fallback_uses_min_relation_cardinality() -> Result<()> {
        use datafusion::logical_expr::JoinType;
        use datafusion::physical_expr::PhysicalExpr;
        use datafusion::physical_expr::expressions::{BinaryExpr, Column};

        let mut graph = QueryGraph::new();
        let schema: Arc<Schema> =
            Arc::new(Schema::new(vec![Field::new("k", DataType::Int32, false)]));

        // No distinct stats available for either side.
        let plan0 = Arc::new(EmptyExec::new(schema.clone()));
        graph.add_relation(RelationNode::new(
            plan0,
            0,
            1_500_000.0,
            1_500_000.0,
            Statistics::new_unknown(&schema),
        ));
        let plan1 = Arc::new(EmptyExec::new(schema.clone()));
        graph.add_relation(RelationNode::new(
            plan1,
            1,
            100_000.0,
            100_000.0,
            Statistics::new_unknown(&schema),
        ));

        // Edge R0.k = R1.k
        let l: Arc<dyn PhysicalExpr> = Arc::new(Column::new("k", 0));
        let r: Arc<dyn PhysicalExpr> = Arc::new(Column::new("k", 0));
        let filter = Arc::new(BinaryExpr::new(l, Operator::Eq, r)) as Arc<dyn PhysicalExpr>;
        let edge = JoinEdge::new(
            JoinSet::new_singleton(0)?,
            JoinSet::new_singleton(1)?,
            filter,
            JoinType::Inner,
            vec![(
                StableColumn {
                    relation_id: 0,
                    column_index: 0,
                    name: "k0".into(),
                },
                StableColumn {
                    relation_id: 1,
                    column_index: 0,
                    name: "k1".into(),
                },
            )],
        );
        graph.add_edge(edge)?;

        let estimator = CardinalityEstimator::new(graph);
        let s01 = JoinSet::from_iter([0, 1])?;
        let edges = estimator.get_edges_contained_in_set(s01);
        assert_eq!(edges.len(), 1);

        // With no stats, TDom should be bounded by the smaller relation (100k), not the larger.
        assert!((estimator.get_tdom_for_edge(edges[0]) - 100_000.0).abs() < 1e-9);
        Ok(())
    }

    #[test]
    fn test_tdom_for_multi_key_edge_uses_all_equivalence_sets() -> Result<()> {
        use datafusion::logical_expr::JoinType;
        use datafusion::physical_expr::PhysicalExpr;
        use datafusion::physical_expr::expressions::{BinaryExpr, Column};

        let mut graph = QueryGraph::new();
        let schema: Arc<Schema> = Arc::new(Schema::new(vec![
            Field::new("k1", DataType::Int32, false),
            Field::new("k2", DataType::Int32, false),
        ]));

        // Ensure edge-level cap doesn't hide the multiplication behavior.
        let huge_card = 1_000_000_000_000.0;

        // R0: k1 distinct=10, k2 distinct=100
        let plan0 = Arc::new(EmptyExec::new(schema.clone()));
        let mut stats0 = Statistics::new_unknown(&schema);
        stats0.column_statistics[0].distinct_count = Precision::Exact(10);
        stats0.column_statistics[1].distinct_count = Precision::Exact(100);
        graph.add_relation(RelationNode::new(plan0, 0, huge_card, huge_card, stats0));

        // R1: k1 distinct=20, k2 distinct=200
        let plan1 = Arc::new(EmptyExec::new(schema.clone()));
        let mut stats1 = Statistics::new_unknown(&schema);
        stats1.column_statistics[0].distinct_count = Precision::Exact(20);
        stats1.column_statistics[1].distinct_count = Precision::Exact(200);
        graph.add_relation(RelationNode::new(plan1, 1, huge_card, huge_card, stats1));

        // Edge: (R0.k1 = R1.k1) AND (R0.k2 = R1.k2)
        let k1_l: Arc<dyn PhysicalExpr> = Arc::new(Column::new("k1", 0));
        let k1_r: Arc<dyn PhysicalExpr> = Arc::new(Column::new("k1", 0));
        let k2_l: Arc<dyn PhysicalExpr> = Arc::new(Column::new("k2", 1));
        let k2_r: Arc<dyn PhysicalExpr> = Arc::new(Column::new("k2", 1));
        let eq1 = Arc::new(BinaryExpr::new(k1_l, Operator::Eq, k1_r)) as Arc<dyn PhysicalExpr>;
        let eq2 = Arc::new(BinaryExpr::new(k2_l, Operator::Eq, k2_r)) as Arc<dyn PhysicalExpr>;
        let filter = Arc::new(BinaryExpr::new(eq1, Operator::And, eq2)) as Arc<dyn PhysicalExpr>;

        graph.add_edge(JoinEdge::new(
            JoinSet::new_singleton(0)?,
            JoinSet::new_singleton(1)?,
            filter,
            JoinType::Inner,
            vec![
                (
                    StableColumn {
                        relation_id: 0,
                        column_index: 0,
                        name: "k1".into(),
                    },
                    StableColumn {
                        relation_id: 1,
                        column_index: 0,
                        name: "k1".into(),
                    },
                ),
                (
                    StableColumn {
                        relation_id: 0,
                        column_index: 1,
                        name: "k2".into(),
                    },
                    StableColumn {
                        relation_id: 1,
                        column_index: 1,
                        name: "k2".into(),
                    },
                ),
            ],
        ))?;

        let estimator = CardinalityEstimator::new(graph);
        let s01 = JoinSet::from_iter([0, 1])?;
        let edges = estimator.get_edges_contained_in_set(s01);
        assert_eq!(edges.len(), 1);

        // For each key, TDom uses the max distinct across the equivalence set: 20 and 200.
        // Multi-key TDom should combine them (product) and not accidentally use only one key.
        assert!((estimator.get_tdom_for_edge(edges[0]) - 4000.0).abs() < 1e-9);
        Ok(())
    }

    #[test]
    fn test_tdom_for_multi_key_edge_is_capped_by_min_relation_cardinality() -> Result<()> {
        use datafusion::logical_expr::JoinType;
        use datafusion::physical_expr::PhysicalExpr;
        use datafusion::physical_expr::expressions::{BinaryExpr, Column};

        let mut graph = QueryGraph::new();
        let schema: Arc<Schema> = Arc::new(Schema::new(vec![
            Field::new("k1", DataType::Int32, false),
            Field::new("k2", DataType::Int32, false),
        ]));

        // Min relation cardinality is small, so the composite-key domain must be capped.
        let small_card = 1000.0;
        let huge_card = 1_000_000_000_000.0;

        // R0: k1 distinct=100, k2 distinct=200
        let plan0 = Arc::new(EmptyExec::new(schema.clone()));
        let mut stats0 = Statistics::new_unknown(&schema);
        stats0.column_statistics[0].distinct_count = Precision::Exact(100);
        stats0.column_statistics[1].distinct_count = Precision::Exact(200);
        graph.add_relation(RelationNode::new(plan0, 0, small_card, small_card, stats0));

        // R1: k1 distinct=100, k2 distinct=200
        let plan1 = Arc::new(EmptyExec::new(schema.clone()));
        let mut stats1 = Statistics::new_unknown(&schema);
        stats1.column_statistics[0].distinct_count = Precision::Exact(100);
        stats1.column_statistics[1].distinct_count = Precision::Exact(200);
        graph.add_relation(RelationNode::new(plan1, 1, huge_card, huge_card, stats1));

        // Edge: (R0.k1 = R1.k1) AND (R0.k2 = R1.k2)
        let k1_l: Arc<dyn PhysicalExpr> = Arc::new(Column::new("k1", 0));
        let k1_r: Arc<dyn PhysicalExpr> = Arc::new(Column::new("k1", 0));
        let k2_l: Arc<dyn PhysicalExpr> = Arc::new(Column::new("k2", 1));
        let k2_r: Arc<dyn PhysicalExpr> = Arc::new(Column::new("k2", 1));
        let eq1 = Arc::new(BinaryExpr::new(k1_l, Operator::Eq, k1_r)) as Arc<dyn PhysicalExpr>;
        let eq2 = Arc::new(BinaryExpr::new(k2_l, Operator::Eq, k2_r)) as Arc<dyn PhysicalExpr>;
        let filter = Arc::new(BinaryExpr::new(eq1, Operator::And, eq2)) as Arc<dyn PhysicalExpr>;

        graph.add_edge(JoinEdge::new(
            JoinSet::new_singleton(0)?,
            JoinSet::new_singleton(1)?,
            filter,
            JoinType::Inner,
            vec![
                (
                    StableColumn {
                        relation_id: 0,
                        column_index: 0,
                        name: "k1".into(),
                    },
                    StableColumn {
                        relation_id: 1,
                        column_index: 0,
                        name: "k1".into(),
                    },
                ),
                (
                    StableColumn {
                        relation_id: 0,
                        column_index: 1,
                        name: "k2".into(),
                    },
                    StableColumn {
                        relation_id: 1,
                        column_index: 1,
                        name: "k2".into(),
                    },
                ),
            ],
        ))?;

        let estimator = CardinalityEstimator::new(graph);
        let s01 = JoinSet::from_iter([0, 1])?;
        let edges = estimator.get_edges_contained_in_set(s01);
        assert_eq!(edges.len(), 1);

        // Uncapped product would be 100 * 200 = 20000, but composite-key domain cannot exceed
        // the smaller input (R0 has 1000 rows).
        assert!((estimator.get_tdom_for_edge(edges[0]) - 1000.0).abs() < 1e-9);
        Ok(())
    }
}
