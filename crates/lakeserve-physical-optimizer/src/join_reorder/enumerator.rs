use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use datafusion::common::JoinType;
use datafusion::common::stats::Precision;
use datafusion::error::{DataFusionError, Result};
use datafusion::physical_plan::joins::PartitionMode;
use lakeserve_common_datafusion::history::Feedback;
use log::{trace, warn};

use crate::join_reorder::cardinality_estimator::{CardinalityEstimator, SetStatistics};
use crate::join_reorder::corrections::{Corrections, Observed};
use crate::join_reorder::cost_model::{CostModel, JoinRows, ProbeFilter};
use crate::join_reorder::dp_plan::{DPPlan, PlanType, Stream};
use crate::join_reorder::graph::{QueryGraph, StableColumn};
use crate::join_reorder::history::HistoryLookup;
use crate::join_reorder::join_set::{JoinSet, JoinSetMap};
use crate::join_reorder::pruning::UnitBounds;
use crate::join_reorder::{JoinReorderOptions, memo};

mod shape;

use shape::CollectRules;
pub use shape::RegionGrouping;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoinReorderFallbackReason {
    EmitThresholdExceeded,
    FullPlanMissing,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoinReorderStatus {
    DpCompleted,
    FallbackRequired(JoinReorderFallbackReason),
}

#[derive(Debug, Clone)]
pub struct JoinReorderSolveResult {
    pub plan: Option<Arc<DPPlan>>,
    pub status: JoinReorderStatus,
    pub emit_count: usize,
}

/// Plan enumerator that implements dynamic programming algorithm to find optimal join order.
pub struct PlanEnumerator {
    pub query_graph: QueryGraph,
    pub dp_table: JoinSetMap<Arc<DPPlan>>,
    cardinality_estimator: CardinalityEstimator,
    cost_model: CostModel,
    /// The width of each relation's rows relative to the mean, by relation id.
    widths: Vec<f64>,
    /// Relations whose width comes from statistics, before filling gaps with the mean.
    known_widths: JoinSet,
    /// The mean bytes of a row of the graph's relations, if their statistics tell it.
    row_width: Option<f64>,
    /// The bytes of a row of each relation in its columns of fixed width, and whether all its
    /// columns have a fixed width, by relation id.
    fixed_widths: Vec<(usize, bool)>,
    /// The bounds of each key column of a relation over the units of its scan, by relation id
    /// and column index, where scans are priced and the bounds known.
    unit_bounds: HashMap<(usize, usize), UnitBounds>,
    /// What the nearest aggregation above the region groups its rows by.
    grouping: Option<RegionGrouping>,
    /// The session's rules for collecting a build, which decide the mode of each join.
    collect_rules: CollectRules,
    /// Counter for tracking the number of plans generated/evaluated
    emit_count: usize,
    options: JoinReorderOptions,
    /// Relations considered "fact anchors" in skewed star/snowflake shapes.
    anchor_relations: JoinSet,
    /// Whether guarded anchor penalties should participate in DP costing.
    enable_fact_anchor_heuristic: bool,
    /// What earlier queries observed of the rows of the graph's sets, if planning keeps it and
    /// it may know a join of them.
    history: Option<HistoryLookup>,
    /// The corrections of the graph's edges from the joins of it the history observed.
    corrections: Option<Corrections>,
    /// The enumerator of the same graph without the history, which costs every pair this one
    /// emits in a table of its own: the join order planning picks without the history, found
    /// in the same enumeration.
    twin: Option<Box<PlanEnumerator>>,
    /// CSG-CMP pairs emitted by the enumerator; used as an exact-enumeration oracle in tests.
    #[cfg(test)]
    emitted_pairs: Vec<(JoinSet, JoinSet, Vec<usize>)>,
}

impl PlanEnumerator {
    fn derive_anchor_relations(
        query_graph: &QueryGraph,
        options: &JoinReorderOptions,
    ) -> (JoinSet, bool) {
        let relation_count = query_graph.relation_count();
        if relation_count == 0 {
            return (JoinSet::new(), false);
        }

        let max_base = query_graph
            .relations
            .iter()
            .map(|relation| {
                if relation.base_cardinality.is_finite() && relation.base_cardinality > 0.0 {
                    relation.base_cardinality
                } else {
                    0.0
                }
            })
            .fold(0.0, f64::max);
        if max_base <= 0.0 {
            return (JoinSet::new(), false);
        }

        let threshold = max_base * options.fact_anchor_relative_threshold;
        let mut anchor_bits = 0u64;
        let mut anchor_total = 0.0;
        let mut total = 0.0;
        let mut anchor_count = 0usize;

        for relation in &query_graph.relations {
            let base = if relation.base_cardinality.is_finite() && relation.base_cardinality > 0.0 {
                relation.base_cardinality
            } else {
                0.0
            };
            total += base;

            if base >= threshold {
                anchor_bits |= 1u64 << relation.relation_id;
                anchor_total += base;
                anchor_count += 1;
            }
        }

        // Defensive fallback: always keep at least one anchor candidate.
        if anchor_bits == 0
            && let Some(relation) = query_graph
                .relations
                .iter()
                .max_by(|left, right| left.base_cardinality.total_cmp(&right.base_cardinality))
        {
            anchor_bits |= 1u64 << relation.relation_id;
            anchor_total = relation.base_cardinality.max(0.0);
            anchor_count = 1;
        }

        let anchors = JoinSet::from_bits(anchor_bits);
        let anchor_share = if total > 0.0 {
            anchor_total / total
        } else {
            0.0
        };
        let max_allowed_anchor_count = (relation_count / 2).max(1);
        let enabled = options.enable_fact_anchor_heuristic
            && relation_count >= options.fact_anchor_min_relations
            && anchor_count > 0
            && anchor_count <= max_allowed_anchor_count
            && anchor_share >= options.fact_anchor_min_share;

        (anchors, enabled)
    }

    fn relation_has_distinct_stat(&self, relation_id: usize, column_index: usize) -> bool {
        self.query_graph
            .get_relation(relation_id)
            .and_then(|relation| relation.statistics.column_statistics.get(column_index))
            .is_some_and(|stats| !matches!(stats.distinct_count, Precision::Absent))
    }

    /// Returns true when join-key NDV confidence is low for this edge.
    ///
    /// We only treat an edge as low confidence when at least one equi-key pair lacks
    /// distinct-count stats on both sides.
    fn edge_is_low_confidence(&self, edge_index: usize) -> bool {
        let Some(edge) = self.query_graph.edges.get(edge_index) else {
            return false;
        };

        if edge.equi_pairs.is_empty() {
            return false;
        }

        edge.equi_pairs.iter().any(|(left, right)| {
            !self.relation_has_distinct_stat(left.relation_id, left.column_index)
                && !self.relation_has_distinct_stat(right.relation_id, right.column_index)
        })
    }

    fn should_apply_fact_anchor_penalty(&self, parent: JoinSet, edge_indices: &[usize]) -> bool {
        if !self.enable_fact_anchor_heuristic {
            return false;
        }
        if !parent.is_disjoint(&self.anchor_relations) {
            return false;
        }

        edge_indices
            .iter()
            .copied()
            .any(|edge_index| self.edge_is_low_confidence(edge_index))
    }

    /// Visit every distinct non-empty union of the neighbor hypernodes.
    fn for_each_neighbor_subset_union<F>(neighbors: &[JoinSet], mut f: F) -> Result<bool>
    where
        F: FnMut(JoinSet) -> Result<bool>,
    {
        if neighbors.is_empty() {
            return Ok(true);
        }
        if neighbors.len() >= usize::BITS as usize {
            return Err(DataFusionError::Internal(format!(
                "Too many neighbor hypernodes to enumerate exactly: {}",
                neighbors.len()
            )));
        }

        let subset_count = 1usize << neighbors.len();
        let mut seen = HashSet::with_capacity(subset_count.saturating_sub(1));
        for mask in 1..subset_count {
            let mut union = JoinSet::new();
            for (idx, neighbor) in neighbors.iter().enumerate() {
                if (mask & (1usize << idx)) != 0 {
                    union |= *neighbor;
                }
            }

            if union.is_empty() || !seen.insert(union.bits()) {
                continue;
            }
            if !f(union)? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    fn union_join_sets(join_sets: &[JoinSet]) -> JoinSet {
        join_sets
            .iter()
            .copied()
            .fold(JoinSet::new(), |acc, join_set| acc | join_set)
    }

    /// Creates a new plan enumerator.
    pub fn new(query_graph: QueryGraph, options: JoinReorderOptions) -> Self {
        // A graph none of whose joins the history knows plans as without it.
        let history = options
            .history
            .clone()
            .map(|history| HistoryLookup::new(history, &query_graph))
            .filter(HistoryLookup::knows_scans)
            .filter(|lookup| {
                lookup
                    .observed_joins()
                    .is_none_or(|joins| !joins.is_empty())
            });
        if options.history.is_some() {
            log::debug!(
                "history: {} of {} relations are scans it may know",
                history.as_ref().map_or(0, HistoryLookup::scan_count),
                query_graph.relations.len()
            );
        }
        let (anchor_relations, enable_fact_anchor_heuristic) =
            Self::derive_anchor_relations(&query_graph, &options);
        let cardinality_estimator = CardinalityEstimator::new(query_graph.clone());
        // Repeated scans have always used observations for the matching sets alone. A
        // leaf key does not identify a unique edge to correct in other sets.
        let corrections = history
            .as_ref()
            .filter(|lookup| !lookup.repeated_scans)
            .and_then(HistoryLookup::observed_joins)
            .map(|joins| {
                let observed = joins
                    .into_iter()
                    .map(|(set, feedback)| {
                        let (rows, exact) = match feedback {
                            Feedback::Exact(rows) => (rows, true),
                            Feedback::AtLeast(rows) => (rows, false),
                        };
                        Observed {
                            set,
                            rows,
                            estimate: cardinality_estimator.estimate(set).rows(),
                            exact,
                        }
                    })
                    .collect::<Vec<_>>();
                let edges = query_graph.edges.iter().map(|edge| edge.join_set).collect();
                Corrections::solve(edges, &observed)
            });
        let (widths, row_width, known_widths) = relative_widths(&query_graph);
        let cost_model = CostModel::new(&options);
        let mut fixed_widths = vec![(0, false); query_graph.relations.len()];
        for relation in &query_graph.relations {
            let schema = relation.plan.schema();
            let widths = schema
                .fields()
                .iter()
                .map(|field| field.data_type().primitive_width());
            if let Some(entry) = fixed_widths.get_mut(relation.relation_id) {
                *entry = (
                    widths.clone().flatten().sum(),
                    widths.clone().all(|width| width.is_some()),
                );
            }
        }
        let unit_bounds = if options.scan_read_weight > 0.0 {
            key_unit_bounds(&query_graph)
        } else {
            HashMap::new()
        };

        Self {
            query_graph,
            dp_table: JoinSetMap::default(),
            cardinality_estimator,
            cost_model,
            widths,
            known_widths,
            row_width,
            fixed_widths,
            unit_bounds,
            grouping: None,
            collect_rules: CollectRules::of(&options),
            emit_count: 0,
            options,
            anchor_relations,
            enable_fact_anchor_heuristic,
            history,
            corrections,
            twin: None,
            #[cfg(test)]
            emitted_pairs: Vec::new(),
        }
    }

    /// This enumerator, for a region whose rows the nearest aggregation above groups by
    /// `grouping`.
    pub fn with_grouping(mut self, grouping: Option<RegionGrouping>) -> Self {
        self.grouping = grouping;
        self
    }

    /// The same enumeration, with the same estimates of the leaves (including observed scan
    /// counts) but no feedback on joins.
    pub fn without_observed_joins(&self) -> Self {
        Self::new(
            self.query_graph.clone(),
            JoinReorderOptions {
                history: None,
                ..self.options.clone()
            },
        )
        .with_grouping(self.grouping.clone())
    }

    /// This enumerator, with `twin` costing every pair it emits as well; `twin` enumerates the
    /// same graph, without the history.
    pub fn with_twin(mut self, twin: PlanEnumerator) -> Self {
        self.twin = Some(Box::new(twin));
        self
    }

    /// The twin, with the join orders it found of the pairs this enumerator emitted.
    pub fn take_twin(&mut self) -> Option<PlanEnumerator> {
        self.twin.take().map(|twin| *twin)
    }

    /// The plan of all relations in the DP table, if enumeration found one.
    pub fn full_plan(&self) -> Option<Arc<DPPlan>> {
        let all = self.create_all_relations_set().ok()?;
        self.dp_table.get(&all).cloned()
    }

    /// The key of this enumeration in the memo of join orders (see [`memo`]), if it is one the
    /// memo may keep: one that found all it may know of the graph's joins before planning.
    pub fn memo_key(&self) -> Option<memo::Key> {
        let options = &self.options;
        let grouping = self.grouping.as_ref();
        match &self.history {
            None => Some(memo::key(&self.query_graph, options, grouping, None)),
            Some(history) => history
                .observed_joins()
                .map(|observed| memo::key(&self.query_graph, options, grouping, Some(&observed))),
        }
    }

    /// Restore only the winning order, for reconstruction or for costing it by another
    /// enumerator. The plans in the memo have no statistics to enumerate further joins with.
    pub fn recall(&mut self, key: memo::Key) -> Option<Arc<DPPlan>> {
        let order = memo::get(key)?;
        let table: JoinSetMap<_> = order.iter().cloned().collect();
        let best = Arc::clone(table.get(&self.create_all_relations_set().ok()?)?);
        self.dp_table = table;
        Some(best)
    }

    /// Keep the winning order alone. A partial table cannot reconstruct the join.
    pub fn remember(&self, key: memo::Key, best: &DPPlan) {
        let mut plans = vec![];
        let mut pending = vec![best.join_set];
        while let Some(set) = pending.pop() {
            let Some(plan) = self.dp_table.get(&set) else {
                return;
            };
            if let PlanType::Join {
                left_set,
                right_set,
                ..
            } = &plan.plan_type
            {
                pending.push(*left_set);
                pending.push(*right_set);
            }
            plans.push((set, Arc::clone(plan)));
        }
        memo::put(key, plans);
    }

    /// Whether planning found what earlier queries observed of the relations.
    pub fn uses_history(&self) -> bool {
        self.history.is_some()
    }

    /// The joins of `plan`, a join order of `table`, by the relations each joins and the edges it
    /// joins them on.
    pub fn joins_of(plan: &DPPlan, table: &JoinSetMap<Arc<DPPlan>>) -> Vec<(JoinSet, Vec<usize>)> {
        let mut joins = vec![];
        let mut pending = vec![plan.join_set];
        while let Some(set) = pending.pop() {
            if let Some(PlanType::Join {
                left_set,
                right_set,
                edge_indices,
            }) = table.get(&set).map(|plan| &plan.plan_type)
            {
                joins.push((set, edge_indices.clone()));
                pending.push(*left_set);
                pending.push(*right_set);
            }
        }
        joins
    }

    /// Whether the rows of `set`, joined on `edges`, are a guess: no query observed them, and an
    /// edge joins on no key, whose estimate is a constant rather than a model of the data.
    pub fn guessed(&mut self, set: JoinSet, edges: &[usize]) -> bool {
        let observed = match &mut self.history {
            Some(history) => history.feedback(set, &self.query_graph).is_some(),
            None => false,
        };
        !observed
            && edges.iter().any(|&edge| {
                self.query_graph
                    .edges
                    .get(edge)
                    .is_none_or(|e| e.equi_pairs.is_empty())
            })
    }

    /// `plan`, a join order of `table`'s (another enumerator's, over the same graph), with the
    /// cardinalities and costs this enumerator estimates for it: to compare join orders that
    /// different estimates chose by the same estimates.
    pub fn costed(
        &mut self,
        plan: &DPPlan,
        table: &JoinSetMap<Arc<DPPlan>>,
    ) -> Result<Arc<DPPlan>> {
        self.ensure_leaf_plans()?;
        match &plan.plan_type {
            PlanType::Leaf { .. } => self.dp_table.get(&plan.join_set).cloned().ok_or_else(|| {
                DataFusionError::Internal("leaf plan missing from the DP table".to_string())
            }),
            PlanType::Join {
                left_set,
                right_set,
                edge_indices,
            } => {
                let child = |set: &JoinSet| {
                    table.get(set).cloned().ok_or_else(|| {
                        DataFusionError::Internal("join subplan missing from its table".to_string())
                    })
                };
                let left = self.costed(child(left_set)?.as_ref(), table)?;
                let right = self.costed(child(right_set)?.as_ref(), table)?;
                let parent = *left_set | *right_set;
                let statistics = self.joined(&left, &right, edge_indices);
                let cardinality = statistics.rows();
                let (mut cost, streams, mode) =
                    self.join_cost(&left, &right, edge_indices, &statistics);
                if self.should_apply_fact_anchor_penalty(parent, edge_indices) {
                    cost += cardinality * self.options.fact_anchor_penalty_multiplier;
                }
                Ok(Arc::new(
                    DPPlan::new_join(
                        *left_set,
                        *right_set,
                        edge_indices.clone(),
                        cost,
                        cardinality,
                    )
                    .with_width(left.width + right.width)
                    .with_streams(streams)
                    .with_mode(mode)
                    .with_statistics(statistics),
                ))
            }
        }
    }

    /// Main method that solves for the optimal join order using DPhyp-style enumeration.
    /// Returns Ok(Some(plan)) if successful, Ok(None) if threshold exceeded.
    #[cfg(test)]
    pub fn solve(&mut self) -> Result<Option<Arc<DPPlan>>> {
        Ok(self.solve_with_status()?.plan)
    }

    /// Solve the join order and return structured status describing whether DP completed or
    /// a greedy fallback is required.
    pub fn solve_with_status(&mut self) -> Result<JoinReorderSolveResult> {
        let relation_count = self.query_graph.relation_count();

        if relation_count == 0 {
            return Err(datafusion::error::DataFusionError::Internal(
                "Cannot solve empty query graph".to_string(),
            ));
        }

        self.init_leaf_plans()?;
        if let Some(twin) = &mut self.twin {
            twin.init_leaf_plans()?;
        }

        // Run DPhyp join enumeration
        let completed = self.join_reorder_by_dphyp()?;

        // Return the plan containing all relations if found; otherwise fallback to greedy.
        let all_relations_set = self.create_all_relations_set()?;
        if let Some(result) = self.dp_table.get(&all_relations_set).cloned() {
            Ok(JoinReorderSolveResult {
                plan: Some(result),
                status: JoinReorderStatus::DpCompleted,
                emit_count: self.emit_count,
            })
        } else if !completed {
            Ok(JoinReorderSolveResult {
                plan: None,
                status: JoinReorderStatus::FallbackRequired(
                    JoinReorderFallbackReason::EmitThresholdExceeded,
                ),
                emit_count: self.emit_count,
            })
        } else {
            warn!(
                "JoinReorder: DPhyp enumeration completed but did not produce a full plan \
                 (relations={}, edges={}, emits={}); falling back to greedy",
                relation_count,
                self.query_graph.edges.len(),
                self.emit_count
            );
            Ok(JoinReorderSolveResult {
                plan: None,
                status: JoinReorderStatus::FallbackRequired(
                    JoinReorderFallbackReason::FullPlanMissing,
                ),
                emit_count: self.emit_count,
            })
        }
    }

    /// Ensure leaf plans exist for all single relations without overwriting existing entries.
    ///
    /// This is used by greedy fallback so it can reuse any DP results that already exist.
    fn ensure_leaf_plans(&mut self) -> Result<()> {
        for relation in &self.query_graph.relations {
            let relation_id = relation.relation_id;
            let join_set = JoinSet::new_singleton(relation_id)?;

            if self.dp_table.contains_key(&join_set) {
                continue;
            }

            let statistics = self.cardinality_estimator.leaf(relation_id);
            let plan = Arc::new(
                DPPlan::new_leaf(relation_id, statistics.rows())?
                    .with_width(self.widths[relation_id])
                    .with_statistics(statistics),
            );

            // Insert into DP table
            self.dp_table.insert(join_set, plan);
        }

        Ok(())
    }

    /// Initialize leaf plans for all single relations.
    fn init_leaf_plans(&mut self) -> Result<()> {
        for relation in &self.query_graph.relations {
            let relation_id = relation.relation_id;
            let join_set = JoinSet::new_singleton(relation_id)?;

            let statistics = self.cardinality_estimator.leaf(relation_id);
            let plan = Arc::new(
                DPPlan::new_leaf(relation_id, statistics.rows())?
                    .with_width(self.widths[relation_id])
                    .with_statistics(statistics),
            );

            // Insert into DP table
            self.dp_table.insert(join_set, plan);
        }

        Ok(())
    }

    /// Compute neighbor hypernodes of a connected subgraph `nodes`, excluding `forbidden`.
    fn neighbors(&mut self, nodes: JoinSet, forbidden: JoinSet) -> Vec<JoinSet> {
        self.query_graph.get_neighbors(nodes, forbidden)
    }

    /// Start enumeration from a single relation index.
    fn process_node_as_start(&mut self, idx: usize) -> Result<bool> {
        let nodes = JoinSet::new_singleton(idx)?;

        // Emit CSG for the starting node
        if !self.emit_csg(nodes)? {
            return Ok(false);
        }

        // Create forbidden set: all ids < min(nodes) plus nodes itself
        let forbidden = JoinSet::from_iter(0..idx)? | nodes;

        // Enlarge recursively
        if !self.enumerate_csg_rec(nodes, forbidden)? {
            return Ok(false);
        }

        Ok(true)
    }

    /// DPhyp join enumeration over connected subgraphs.
    fn join_reorder_by_dphyp(&mut self) -> Result<bool> {
        // Start from all single relations in descending order
        for idx in (0..self.query_graph.relation_count()).rev() {
            if !self.process_node_as_start(idx)? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Emit CSG for a connected subgraph `nodes`, and enumerate its CMPs.
    fn emit_csg(&mut self, nodes: JoinSet) -> Result<bool> {
        // If nodes already include all relations, nothing to do
        if nodes.cardinality() as usize == self.query_graph.relation_count() {
            return Ok(true);
        }

        // Build initial forbidden set
        let min_idx = nodes.iter().min().unwrap_or(0);
        let forbidden = nodes | JoinSet::from_iter(0..min_idx)?;

        let neighbors = self.neighbors(nodes, forbidden);
        if neighbors.is_empty() {
            return Ok(true);
        }

        // Grow the exclusion set monotonically while walking neighbors in canonical order.
        // This keeps each complement assigned to the first neighbor hypernode that can seed it.
        let mut processed_neighbors = JoinSet::new();
        for &nbr_set in &neighbors {
            let edge_indices = self.query_graph.get_connecting_edge_indices(nodes, nbr_set);

            if !edge_indices.is_empty() && !self.try_emit_csg_cmp(nodes, nbr_set, edge_indices)? {
                return Ok(false);
            }

            let cmp_forbidden = forbidden | processed_neighbors;
            if !self.enumerate_cmp_rec(nodes, nbr_set, cmp_forbidden)? {
                return Ok(false);
            }

            processed_neighbors |= nbr_set;
        }

        Ok(true)
    }

    /// Enumerate CSG recursively by extending `nodes` with neighbors not in `forbidden`.
    fn enumerate_csg_rec(&mut self, nodes: JoinSet, forbidden: JoinSet) -> Result<bool> {
        let neighbors = self.neighbors(nodes, forbidden);
        if neighbors.is_empty() {
            return Ok(true);
        }

        // Generate all non-empty neighbor subsets and union with current nodes
        if !Self::for_each_neighbor_subset_union(&neighbors, |subset_join_set| {
            let new_set = nodes | subset_join_set;
            if self.dp_table.contains_key(&new_set)
                && new_set.cardinality() > nodes.cardinality()
                && !self.emit_csg(new_set)?
            {
                return Ok(false);
            }
            Ok(true)
        })? {
            return Ok(false);
        }

        // Forbidden set includes current neighbors to avoid duplicates
        let neighbors_set = Self::union_join_sets(&neighbors);
        let new_forbidden = forbidden | neighbors_set;

        // Recurse on each union set under updated forbidden set
        if !Self::for_each_neighbor_subset_union(&neighbors, |subset_join_set| {
            let set = nodes | subset_join_set;
            if !self.enumerate_csg_rec(set, new_forbidden)? {
                return Ok(false);
            }
            Ok(true)
        })? {
            return Ok(false);
        }

        Ok(true)
    }

    /// Enumerate CMP recursively: extend `right` until valid CSG-CMP pairs are reached.
    fn enumerate_cmp_rec(
        &mut self,
        left: JoinSet,
        right: JoinSet,
        forbidden: JoinSet,
    ) -> Result<bool> {
        let neighbors = self.neighbors(right, forbidden);
        if neighbors.is_empty() {
            return Ok(true);
        }

        // Generate all non-empty neighbor subsets and union with current right set
        if !Self::for_each_neighbor_subset_union(&neighbors, |subset_join_set| {
            let combined = right | subset_join_set;
            if combined.cardinality() > right.cardinality() && self.dp_table.contains_key(&combined)
            {
                let edge_indices = self.query_graph.get_connecting_edge_indices(left, combined);
                if !edge_indices.is_empty()
                    && !self.try_emit_csg_cmp(left, combined, edge_indices)?
                {
                    return Ok(false);
                }
            }
            Ok(true)
        })? {
            return Ok(false);
        }

        // Forbidden set includes current neighbors to avoid duplicates
        let neighbors_set = Self::union_join_sets(&neighbors);
        let new_forbidden = forbidden | neighbors_set;

        // Recurse on each combined set under updated forbidden set
        if !Self::for_each_neighbor_subset_union(&neighbors, |subset_join_set| {
            let set = right | subset_join_set;
            if !self.enumerate_cmp_rec(left, set, new_forbidden)? {
                return Ok(false);
            }
            Ok(true)
        })? {
            return Ok(false);
        }

        Ok(true)
    }

    /// Attempt to emit a CSG-CMP pair, respecting the emit threshold.
    fn try_emit_csg_cmp(
        &mut self,
        left: JoinSet,
        right: JoinSet,
        edge_indices: Vec<usize>,
    ) -> Result<bool> {
        self.emit_count += 1;
        if self.emit_count > self.options.emit_threshold {
            trace!(
                "JoinReorder: DPhyp emit threshold exceeded at {} emits",
                self.emit_count
            );
            return Ok(false);
        }
        #[cfg(test)]
        self.emitted_pairs.push((left, right, edge_indices.clone()));
        let _ = self.emit_csg_cmp(left, right, &edge_indices)?;
        if let Some(twin) = &mut self.twin {
            let _ = twin.emit_csg_cmp(left, right, &edge_indices)?;
        }
        Ok(true)
    }

    /// Join two subplans and record the best plan for their union in the DP table.
    fn emit_csg_cmp(
        &mut self,
        left: JoinSet,
        right: JoinSet,
        edge_indices: &[usize],
    ) -> Result<f64> {
        let parent = left | right;

        // Both subplans must exist in the DP table
        let left_plan = match self.dp_table.get(&left) {
            Some(p) => p.clone(),
            None => return Ok(f64::INFINITY),
        };
        let right_plan = match self.dp_table.get(&right) {
            Some(p) => p.clone(),
            None => return Ok(f64::INFINITY),
        };

        if !self
            .query_graph
            .is_join_pair_legal(left, right, edge_indices)
        {
            return Ok(f64::INFINITY);
        }

        // Estimate join cardinality and cost
        let statistics = self.joined(&left_plan, &right_plan, edge_indices);
        let new_cardinality = statistics.rows();
        let (swapped, (mut new_cost, streams, mode)) =
            self.cheaper_order(&left_plan, &right_plan, edge_indices, &statistics);
        let (physical_left, physical_right) = if swapped {
            (right, left)
        } else {
            (left, right)
        };
        if self.should_apply_fact_anchor_penalty(parent, edge_indices) {
            new_cost += new_cardinality * self.options.fact_anchor_penalty_multiplier;
        }

        let new_plan = Arc::new(
            DPPlan::new_join(
                physical_left,
                physical_right,
                edge_indices.to_vec(),
                new_cost,
                new_cardinality,
            )
            .with_width(left_plan.width + right_plan.width)
            .with_streams(streams)
            .with_mode(mode)
            .with_statistics(statistics),
        );

        // Update DP table if cost is better
        let should_update = match self.dp_table.get(&parent) {
            Some(existing) => new_plan.cost < existing.cost,
            None => true,
        };

        if should_update {
            self.dp_table.insert(parent, new_plan);
        }

        Ok(new_cost)
    }

    /// The dynamic filter that a join of `build` and `probe` by `edge_indices`, expected to
    /// match `pairs` pairs of rows on its keys, applies to the probe side: the relation whose
    /// columns the probe keys all are, the fraction of the probe rows that the filter keeps, the
    /// rows it looks up, those of the relation that the filters of the probe side keep, and the
    /// keys it reads.
    ///
    /// The filter keeps the probe rows whose keys the build holds: the rows that find a match
    /// in the join's estimate, its pairs over the build's rows per key. It reads the keys alone,
    /// so it keeps the rows whose pairs the join's other conditions drop. Estimating a filtered
    /// probe side as its semijoin, by the estimates of the joins, keeps the filtered plan's
    /// intermediate results in agreement with the estimates of the joins above it, as
    /// bitvector-aware optimization does.
    fn probe_filter(
        &self,
        build: &DPPlan,
        probe: &DPPlan,
        edge_indices: &[usize],
        pairs: f64,
    ) -> Option<ProbeFilter> {
        let (mut build_keys, mut probe_keys) = (vec![], vec![]);
        for &index in edge_indices {
            let edge = self.query_graph.edges.get(index)?;
            if edge.join_type != JoinType::Inner {
                return None;
            }
            for (a, b) in &edge.equi_pairs {
                let in_probe = |column: &StableColumn| {
                    probe.join_set.bits() & (1u64 << column.relation_id) != 0
                };
                match (in_probe(a), in_probe(b)) {
                    (false, true) => {
                        build_keys.push(a);
                        probe_keys.push(b);
                    }
                    (true, false) => {
                        build_keys.push(b);
                        probe_keys.push(a);
                    }
                    _ => return None,
                }
            }
        }
        let relation = probe_keys.first()?.relation_id;
        if probe_keys.iter().any(|key| key.relation_id != relation) {
            return None;
        }
        let read = self.unit_read(build, &build_keys, &probe_keys);
        // The build's distinct keys: of one key, as the statistics of the build count them, and
        // of several, as their relation's statistics count their combinations.
        let distinct = match build_keys.as_slice() {
            [key] => build.output_statistics().distinct(key),
            _ => None,
        };
        let (build_rows, probe_rows) = (build.expected(), probe.expected());
        let build_keys = distinct
            .or_else(|| self.cardinality_estimator.key_distinct(&build_keys))
            .map_or(build_rows, |distinct| distinct.min(build_rows));
        let matched = if build_rows > 0.0 && probe_rows > 0.0 {
            pairs * build_keys / (build_rows * probe_rows)
        } else {
            0.0
        };
        let node = self.query_graph.get_relation(relation)?;
        let rows = node.initial_cardinality;
        let scan = self
            .cost_model
            .scan(node.base_cardinality, self.widths[relation]);
        if read < 1.0 {
            trace!(
                "scan pricing: a build of {:?} leaves {read:.3} of relation {relation}'s scan, of cost {scan:.0}",
                build.join_set
            );
        }
        // The columns the filter reads: keys that equal one probe column to several of the
        // build's, as an implied edge adds, read it once.
        let mut columns: Vec<_> = probe_keys.iter().map(|key| key.column_index).collect();
        columns.sort_unstable();
        columns.dedup();
        Some(ProbeFilter {
            relation,
            kept: matched.min(1.0),
            rows: rows * probe.kept(relation),
            keys: columns.len(),
            read,
            scan,
        })
    }

    /// The share of the probe relation's scan that a dynamic filter of `build_keys` on
    /// `probe_keys` leaves to read: the least that the bounds of one of the build's keys leave
    /// of the units of its scan (see [`UnitBounds::kept`]); 1 where they are not known.
    fn unit_read(
        &self,
        build: &DPPlan,
        build_keys: &[&StableColumn],
        probe_keys: &[&StableColumn],
    ) -> f64 {
        if self.unit_bounds.is_empty() {
            return 1.0;
        }
        let statistics = build.output_statistics();
        build_keys
            .iter()
            .zip(probe_keys)
            .filter_map(|(build_key, probe_key)| {
                let units = self
                    .unit_bounds
                    .get(&(probe_key.relation_id, probe_key.column_index))?;
                let (low, high) = statistics.bounds(build_key)?;
                units.kept(low, high)
            })
            .fold(1.0, f64::min)
    }

    /// The cost of joining `build` and `probe` by `edge_indices` into the rows of `joined`, with
    /// the dynamic filter of the build on the probe side, its streams, and the join's mode. The
    /// mode follows the counts of rows, as the rules after the reorder decide it; the cost, the
    /// rows the plans are expected to hold.
    fn join_cost(
        &self,
        build: &DPPlan,
        probe: &DPPlan,
        edge_indices: &[usize],
        joined: &SetStatistics,
    ) -> (f64, Vec<Stream>, PartitionMode) {
        let filter = self.probe_filter(build, probe, edge_indices, joined.pairs());
        let shape = self.join_build(build, probe, edge_indices, joined.rows());
        let (cost, streams) = self.cost_model.join(
            build,
            probe,
            JoinRows {
                expected: joined.expected(),
                pairs: joined.pairs(),
            },
            filter,
            shape,
            self.query_graph.skips_probe_without_build(edge_indices),
        );
        (cost, streams, shape.mode)
    }

    /// The cheaper physical order of a join of `left` and `right` by `edge_indices` into the rows
    /// of `joined`, where the edges allow either: whether `right` builds, and the join's cost,
    /// streams and mode.
    fn cheaper_order(
        &self,
        left: &DPPlan,
        right: &DPPlan,
        edge_indices: &[usize],
        joined: &SetStatistics,
    ) -> (bool, (f64, Vec<Stream>, PartitionMode)) {
        let forward = self.join_cost(left, right, edge_indices, joined);
        if self.query_graph.can_swap_physical_order(edge_indices) {
            let reverse = self.join_cost(right, left, edge_indices, joined);
            if reverse.0 < forward.0 {
                return (true, reverse);
            }
        }
        (false, forward)
    }

    /// Create a JoinSet containing all relations.
    fn create_all_relations_set(&self) -> Result<JoinSet> {
        let relation_count = self.query_graph.relation_count();
        JoinSet::from_iter(0..relation_count)
    }

    /// The statistics of `left` and `right` joined by `edges`: the session's estimate of the join
    /// (see [`CardinalityEstimator::join`]) from theirs, corrected by the factors of the edges it
    /// joins on, or what the history observed of the set it joins.
    fn joined(&mut self, left: &DPPlan, right: &DPPlan, edges: &[usize]) -> Arc<SetStatistics> {
        let parent = left.join_set | right.join_set;
        let estimate = self.cardinality_estimator.join(
            (left.join_set, &left.output_statistics()),
            (right.join_set, &right.output_statistics()),
            edges,
        );
        let factor = self.corrections.as_ref().map_or(1.0, |corrections| {
            corrections.factor(parent)
                / (corrections.factor(left.join_set) * corrections.factor(right.join_set))
        });
        let corrected = estimate.rows() * factor;
        let rows = self.observed(parent, corrected);
        Arc::new(if rows == estimate.rows() {
            estimate
        } else if rows == corrected {
            // A correction scales what the estimate expects as it scales its count.
            let expected = estimate.expected() * factor;
            estimate.with_expected(rows, expected)
        } else {
            estimate.with_rows(rows)
        })
    }

    /// `estimate` of the rows of `set` joined, or what earlier queries observed of them.
    fn observed(&mut self, set: JoinSet, estimate: f64) -> f64 {
        match &mut self.history {
            Some(history) => history.adjust(set, &self.query_graph, estimate),
            None => estimate,
        }
    }

    /// Greedy join reorder algorithm as fallback when DP exceeds threshold.
    ///
    /// This fallback constructs a linear tree, each join adding one relation as its build or its
    /// probe side, to avoid catastrophic bushy plans on large star/snowflake schemas.
    pub fn solve_greedy(&mut self) -> Result<Arc<DPPlan>> {
        let relation_count = self.query_graph.relation_count();

        if relation_count == 0 {
            return Err(DataFusionError::Internal(
                "Cannot solve empty query graph".to_string(),
            ));
        }

        // Ensure leaf plans exist so greedy can run even when called standalone.
        self.ensure_leaf_plans()?;

        // If DP (even partial) already produced a full plan, prefer it directly.
        let all_relations_set = self.create_all_relations_set()?;
        if let Some(plan) = self.dp_table.get(&all_relations_set).cloned() {
            return Ok(plan);
        }

        if relation_count == 1 {
            let relation_id = self
                .query_graph
                .relations
                .first()
                .map(|relation| relation.relation_id)
                .ok_or_else(|| {
                    DataFusionError::Internal(
                        "Expected one relation but query graph is empty".to_string(),
                    )
                })?;
            let single_relation_set = JoinSet::new_singleton(relation_id)?;
            return self
                .dp_table
                .get(&single_relation_set)
                .cloned()
                .ok_or_else(|| DataFusionError::Internal("Single relation not found".to_string()));
        }

        // Start from the largest base relation (typically fact table in star/snowflake schemas).
        let start_relation = self
            .query_graph
            .relations
            .iter()
            .max_by(|left, right| {
                left.initial_cardinality
                    .total_cmp(&right.initial_cardinality)
            })
            .map(|relation| relation.relation_id)
            .ok_or_else(|| {
                DataFusionError::Internal("Failed to determine greedy start relation".to_string())
            })?;

        let mut current_set = JoinSet::new_singleton(start_relation)?;
        let mut current_plan = self.dp_table.get(&current_set).cloned().ok_or_else(|| {
            DataFusionError::Internal("Start relation plan not found in DP table".to_string())
        })?;
        let mut remaining = all_relations_set - current_set;

        // Grow the plan one relation at a time to keep the tree linear.
        while remaining.bits() != 0 {
            let mut best_next_rel: Option<usize> = None;
            let mut best_edges = Vec::new();
            let mut best_cardinality = f64::INFINITY;
            let mut best_cost = f64::INFINITY;
            let mut best_join = (false, vec![], PartitionMode::Partitioned);
            let mut best_statistics = None;

            // Prefer connected extensions first.
            for next_rel in remaining.iter() {
                let next_set = JoinSet::new_singleton(next_rel)?;
                let next_plan = self.dp_table.get(&next_set).ok_or_else(|| {
                    DataFusionError::Internal(format!(
                        "Leaf plan for relation {} not found in DP table",
                        next_rel
                    ))
                })?;

                let edge_indices = self
                    .query_graph
                    .get_connecting_edge_indices(current_set, next_set);
                if edge_indices.is_empty() {
                    continue;
                }

                let next_plan = Arc::clone(next_plan);
                let statistics = self.joined(&current_plan, &next_plan, &edge_indices);
                let new_cardinality = statistics.rows();
                let (swapped, (new_cost, streams, mode)) =
                    self.cheaper_order(&current_plan, &next_plan, &edge_indices, &statistics);

                if new_cardinality < best_cardinality
                    || (new_cardinality == best_cardinality && new_cost < best_cost)
                {
                    best_next_rel = Some(next_rel);
                    best_edges = edge_indices;
                    best_cardinality = new_cardinality;
                    best_cost = new_cost;
                    best_join = (swapped, streams, mode);
                    best_statistics = Some(statistics);
                }
            }

            // If no connected relation exists, use a penalized cross join fallback.
            if best_next_rel.is_none() {
                for next_rel in remaining.iter() {
                    let next_set = JoinSet::new_singleton(next_rel)?;
                    let next_plan = self.dp_table.get(&next_set).ok_or_else(|| {
                        DataFusionError::Internal(format!(
                            "Leaf plan for relation {} not found in DP table",
                            next_rel
                        ))
                    })?;

                    let next_plan = Arc::clone(next_plan);
                    let statistics = self.joined(&current_plan, &next_plan, &[]);
                    let new_cardinality = statistics.rows();
                    let (swapped, (new_cost, streams, mode)) =
                        self.cheaper_order(&current_plan, &next_plan, &[], &statistics);
                    let new_cost = new_cost + 1_000_000.0;

                    if new_cardinality < best_cardinality
                        || (new_cardinality == best_cardinality && new_cost < best_cost)
                    {
                        best_next_rel = Some(next_rel);
                        best_edges = Vec::new();
                        best_cardinality = new_cardinality;
                        best_cost = new_cost;
                        best_join = (swapped, streams, mode);
                        best_statistics = Some(statistics);
                    }
                }
            }

            let next_rel = best_next_rel.ok_or_else(|| {
                DataFusionError::Internal(
                    "Failed to select next relation in greedy algorithm".to_string(),
                )
            })?;

            let next_set = JoinSet::new_singleton(next_rel)?;
            let next_join_set = current_set | next_set;
            let next_width = self.widths[next_rel];
            let (swapped, streams, mode) = best_join;
            let (build, probe) = if swapped {
                (next_set, current_set)
            } else {
                (current_set, next_set)
            };
            let mut new_plan =
                DPPlan::new_join(build, probe, best_edges, best_cost, best_cardinality)
                    .with_width(current_plan.width + next_width)
                    .with_streams(streams)
                    .with_mode(mode);
            if let Some(statistics) = best_statistics {
                new_plan = new_plan.with_statistics(statistics);
            }
            let new_plan = Arc::new(new_plan);

            self.dp_table.insert(next_join_set, new_plan.clone());
            current_set = next_join_set;
            current_plan = new_plan;
            remaining -= next_set;
        }

        Ok(current_plan)
    }
}

/// The width of each relation's rows, by relation id, relative to the mean width of those whose
/// statistics tell it, and that mean in bytes, if any tell it. Relations without it count as of
/// mean width and are left out of the returned set.
fn relative_widths(query_graph: &QueryGraph) -> (Vec<f64>, Option<f64>, JoinSet) {
    let widths = query_graph
        .relations
        .iter()
        .map(|relation| {
            let statistics = &relation.statistics;
            match (
                statistics.total_byte_size.get_value(),
                statistics.num_rows.get_value(),
            ) {
                (Some(&bytes), Some(&rows)) if bytes > 0 && rows > 0 => {
                    Some(bytes as f64 / rows as f64)
                }
                _ => None,
            }
        })
        .collect::<Vec<_>>();
    let known = widths.iter().flatten().copied().collect::<Vec<_>>();
    let mean = known.iter().sum::<f64>() / known.len().max(1) as f64;
    let mut known_widths = JoinSet::new();
    let mut relative = vec![1.0; query_graph.relations.len()];
    for (relation, width) in query_graph.relations.iter().zip(widths) {
        if let Some(width) = width {
            relative[relation.relation_id] = width / mean;
            if let Ok(set) = JoinSet::new_singleton(relation.relation_id) {
                known_widths |= set;
            }
        }
    }
    (relative, (!known.is_empty()).then_some(mean), known_widths)
}

/// The bounds of each key column of the graph's relations over the units of its scan, where
/// the relation reads a Parquet scan that bounds it (see [`UnitBounds::of`]).
fn key_unit_bounds(graph: &QueryGraph) -> HashMap<(usize, usize), UnitBounds> {
    let mut bounds = HashMap::new();
    let columns = graph
        .edges
        .iter()
        .flat_map(|edge| edge.equi_pairs.iter())
        .flat_map(|(a, b)| [a, b]);
    for column in columns {
        let key = (column.relation_id, column.column_index);
        if bounds.contains_key(&key) {
            continue;
        }
        let Some(relation) = graph.get_relation(column.relation_id) else {
            continue;
        };
        let schema = relation.plan.schema();
        let Some(field) = schema.fields().get(column.column_index) else {
            continue;
        };
        if let Some(units) = UnitBounds::of(&relation.plan, field.name()) {
            bounds.insert(key, units);
        }
    }
    bounds
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests;
