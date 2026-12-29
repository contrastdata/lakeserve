use std::fmt::{Debug, Formatter};
use std::sync::{Arc, Mutex};

use datafusion::common::JoinType;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::config::ConfigOptions;
use datafusion::error::{DataFusionError, Result};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_optimizer::{ConfigOnlyContext, PhysicalOptimizerContext};
use datafusion::physical_plan::aggregates::AggregateExec;
use datafusion::physical_plan::joins::HashJoinExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::{ExecutionPlan, displayable, replace_children_if_necessary};
use lakeserve_common_datafusion::history::{CardinalityHistory, observed_joins_hidden};
use log::{debug, trace, warn};

use crate::PhysicalOptimizerRule;
use crate::join_reorder::builder::{
    ColumnMap, ColumnMapEntry, GraphBuilder, is_trivial_projection,
};
use crate::join_reorder::dp_plan::DPPlan;
use crate::join_reorder::enumerator::{
    JoinReorderFallbackReason, JoinReorderStatus, PlanEnumerator, RegionGrouping,
};
use crate::join_reorder::graph::StableColumn;
use crate::join_reorder::join_set::JoinSetSet;
use crate::join_reorder::key_casts::lower_key_casts;
use crate::join_reorder::reconstructor::PlanReconstructor;
use crate::join_shape::Grouping;
use crate::statistics::{SessionStatistics, session_statistics};

mod builder;
mod cardinality_estimator;
mod corrections;
mod cost_model;
mod dp_plan;
mod early_filter;
pub use early_filter::reduce_join_groups;
mod enumerator;
mod graph;
mod history;
mod join_set;
mod key_casts;
mod memo;
mod pruning;
mod reconstructor;

#[derive(Debug, Clone)]
pub struct JoinReorderOptions {
    pub max_relations: usize,
    pub emit_threshold: usize,
    pub enable_fact_anchor_heuristic: bool,
    pub fact_anchor_min_relations: usize,
    pub fact_anchor_relative_threshold: f64,
    pub fact_anchor_min_share: f64,
    pub fact_anchor_penalty_multiplier: f64,
    pub build_side_weight: f64,
    pub probe_side_weight: f64,
    /// The weight of the rows a dynamic filter looks up in a scan, for each of its key columns:
    /// a decode and a hash of their keys and a membership test, without the probe's output or a
    /// move of the rows.
    pub filter_lookup_weight: f64,
    pub output_weight: f64,
    /// The weight of rows against bytes in the size of a join's inputs and output, as Spark's
    /// `spark.sql.cbo.joinReorder.card.weight`: 1 counts rows only.
    pub row_count_weight: f64,
    /// The weight of the rows a join moves between partitions: both inputs of a partitioned
    /// join, the build side of a collected one.
    pub network_weight: f64,
    /// The weight of the rows a scan reads, which a dynamic filter whose keys' bounds rule out
    /// files or row groups of the scan does not read (see `pruning`). The default, 0, leaves
    /// scans unpriced: every plan reads every scan in full.
    pub scan_read_weight: f64,
    /// The bytes and rows below which join selection collects a build: the session's
    /// `hash_join_single_partition_threshold` and `_rows`.
    pub collect_bytes: usize,
    pub collect_rows: usize,
    /// The partitions of the query, among which a collected build is shared.
    pub partitions: usize,
    /// The rows that earlier queries observed of scans and joins, which take the place of
    /// estimates of the same (see `lakeserve_common_datafusion::history`).
    pub history: Option<Arc<CardinalityHistory>>,
}

impl Default for JoinReorderOptions {
    fn default() -> Self {
        Self {
            max_relations: 12,
            emit_threshold: 10_000,
            enable_fact_anchor_heuristic: true,
            fact_anchor_min_relations: 5,
            fact_anchor_relative_threshold: 0.25,
            fact_anchor_min_share: 0.55,
            fact_anchor_penalty_multiplier: 8.0,
            build_side_weight: 1.0,
            probe_side_weight: 0.1,
            filter_lookup_weight: 0.02,
            output_weight: 1.0,
            row_count_weight: 0.7,
            network_weight: 1.0,
            scan_read_weight: 0.0,
            collect_bytes: 1024 * 1024,
            collect_rows: 128 * 1024,
            partitions: 1,
            history: None,
        }
    }
}

pub struct JoinReorder {
    options: JoinReorderOptions,
    /// Where the estimates of the joins it plans go, if anywhere (see [`Self::with_estimates`]).
    estimates: Option<Arc<Mutex<Vec<JoinEstimate>>>>,
    /// Per-region outcome trace recorded by `try_optimize_region` for tests.
    #[cfg(test)]
    recorded_outcomes: Mutex<Vec<RegionOutcome>>,
}

/// The rows that the reorder estimates of a join it planned, beside the session's estimate of the
/// join as planned. The reorder decides the join's shape by its estimate, and every later rule by
/// the session's: without a history, both come from one estimate of joins, and agree.
#[derive(Debug, Clone, PartialEq)]
pub struct JoinEstimate {
    /// The relations of the region that the join joins.
    pub relations: u32,
    pub reorder_rows: f64,
    pub session_rows: Option<usize>,
    /// The pairs of rows that the join matches on its keys, by the reorder's estimate: its rows,
    /// and those its filter drops.
    pub pairs: f64,
}

impl JoinEstimate {
    /// How many times the larger of the two estimates is the smaller, if the session estimates
    /// the join; each counts at least one row.
    pub fn divergence(&self) -> Option<f64> {
        let session = self.session_rows? as f64;
        let (low, high) = if session < self.reorder_rows {
            (session, self.reorder_rows)
        } else {
            (self.reorder_rows, session)
        };
        Some(high.max(1.0) / low.max(1.0))
    }

    /// How many pairs of rows the join matches on its keys for each row that its filter keeps.
    pub fn pairs_per_row(&self) -> f64 {
        self.pairs / self.reorder_rows.max(1.0)
    }
}

/// Outcome of running the enumerator on a single reorderable region.
///
/// `path` records which terminal branch the rule took, so tests can check the DP/greedy fallback
/// dispatcher without inspecting logs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RegionOutcome {
    pub relation_count: usize,
    pub emit_count: usize,
    pub path: RegionOutcomePath,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RegionOutcomePath {
    /// DP enumeration completed and produced a full plan.
    DpCompleted,
    /// DP gave up because the emit budget was exhausted; greedy left-deep was used instead.
    GreedyFallbackEmitThreshold,
    /// DP completed without producing a full plan (e.g. disconnected graph); greedy fallback.
    GreedyFallbackFullPlanMissing,
}

impl JoinReorder {
    pub fn new(options: JoinReorderOptions) -> Self {
        Self {
            options,
            estimates: None,
            #[cfg(test)]
            recorded_outcomes: Mutex::new(Vec::new()),
        }
    }

    /// The rule, adding the estimate of each join it plans to `estimates`, so that a test can
    /// compare the estimates the reorder plans with to those every later rule reads.
    pub fn with_estimates(mut self, estimates: Arc<Mutex<Vec<JoinEstimate>>>) -> Self {
        self.estimates = Some(estimates);
        self
    }

    /// Drain and return the per-region outcomes recorded since the last call. Intended for
    /// tests; production code should not depend on this trace.
    #[cfg(test)]
    pub fn take_recorded_outcomes(&self) -> Vec<RegionOutcome> {
        match self.recorded_outcomes.lock() {
            Ok(mut guard) => std::mem::take(&mut *guard),
            // A poisoned mutex means a previous test panicked while holding the lock; recover
            // by dropping whatever partial data was there.
            Err(poisoned) => {
                let mut guard = poisoned.into_inner();
                std::mem::take(&mut *guard)
            }
        }
    }

    #[cfg(test)]
    fn record_outcome(&self, outcome: RegionOutcome) {
        if let Ok(mut guard) = self.recorded_outcomes.lock() {
            guard.push(outcome);
        }
    }

    #[cfg(not(test))]
    fn record_outcome(&self, _outcome: RegionOutcome) {}
}

impl Default for JoinReorder {
    fn default() -> Self {
        Self::new(JoinReorderOptions::default())
    }
}

impl PhysicalOptimizerRule for JoinReorder {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.optimize_with_context(plan, &ConfigOnlyContext::new(config))
    }

    fn optimize_with_context(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        context: &dyn PhysicalOptimizerContext,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let config = context.config_options();
        trace!("JoinReorder: Entering optimization rule.");
        trace!(
            "JoinReorder: Input plan:\n{}",
            displayable(plan.as_ref()).indent(true)
        );

        // Without a hash join there are no keys to copy and no region to reorder.
        if !plan.exists(|node| Ok(node.is::<HashJoinExec>()))? {
            return Ok(plan);
        }

        let plan = lower_key_casts(plan)?;
        let statistics = session_statistics(context);
        // Search and optimize reorderable regions. We traverse bottom-up so nested reorderable
        // regions inside "leaf" plans (as seen by a higher-level region) are also visited.
        let options = JoinReorderOptions {
            collect_bytes: config.optimizer.hash_join_single_partition_threshold,
            collect_rows: config.optimizer.hash_join_single_partition_threshold_rows,
            partitions: config.execution.target_partitions,
            // A query planned without the history, or without the joins it observed, to time it
            // so, does without them here.
            history: self
                .options
                .history
                .clone()
                .filter(|_| !observed_joins_hidden()),
            ..self.options.clone()
        };
        // The query graph's relations are estimated by the session's statistics, with the rows
        // the history observed of them as every other rule sees them; the enumerator adds what
        // it observed of their joins. So the join order planned without observed joins is the
        // one planning picks when the reorder keeps no history.
        self.find_and_optimize_regions(plan, &options, &statistics)
    }

    fn name(&self) -> &str {
        "JoinReorder"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

impl JoinReorder {
    /// Recursively searches for reorderable join regions bottom-up.
    fn find_and_optimize_regions(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        options: &JoinReorderOptions,
        statistics: &SessionStatistics<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.optimize_regions(plan, options, statistics, None, Some(false))
    }

    /// [`Self::find_and_optimize_regions`] of `plan`, which a region rooted above it holds whole
    /// if `absorbed` is `Some(true)`; `None` tries a region at every node, as for a region whose
    /// root failed. The region's root reorders all its relations at once, so the joins
    /// within it plan no region of their own: a region of no more than `max_relations` relations
    /// is built whole from its root, seen through every inner join and plain projection. A larger
    /// one is cut where the graph fills, so each of its joins is tried in turn, bottom-up.
    /// `grouping` tells what the nearest aggregation above `plan` groups its rows by.
    fn optimize_regions(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        options: &JoinReorderOptions,
        statistics: &SessionStatistics<'_>,
        grouping: Option<&Grouping>,
        absorbed: Option<bool>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        trace!("find_and_optimize_regions: Processing {}", plan.name());
        let original = Arc::clone(&plan);
        let seen_through = sees_through(plan.as_ref());
        let size = (seen_through && absorbed == Some(false)).then(|| region_size(plan.as_ref()));
        let children_absorbed = absorbed.map(|absorbed| {
            seen_through && (absorbed || size.is_some_and(|size| size <= options.max_relations))
        });

        // Optimize children first so any nested reorderable regions inside "leaf" plans
        // (from the perspective of the current region) are not skipped.
        let groupings = Grouping::of_children(&plan, grouping);
        let optimized_children = plan
            .children()
            .into_iter()
            .zip(&groupings)
            .map(|(child, below)| {
                self.optimize_regions(
                    Arc::clone(child),
                    options,
                    statistics,
                    below.as_ref(),
                    children_absorbed,
                )
            })
            .collect::<Result<Vec<_>>>()?;

        let plan = if optimized_children.is_empty() {
            plan
        } else {
            replace_children_if_necessary(plan, optimized_children)?
        };
        // The graph builder treats a boundary as a single relation. Its children
        // have already been optimized, so estimating that relation here is wasted.
        if !seen_through || absorbed == Some(true) || size.is_some_and(|size| size <= 2) {
            return Ok(plan);
        }

        // Attempt to optimize a reorderable region rooted at this node.
        // Soft fallback: if join reordering fails for any reason, log a warning and return
        // the plan with optimized children.
        match self.try_optimize_region(Arc::clone(&plan), options, statistics, grouping) {
            Ok(Some(new_plan)) => Ok(new_plan),
            Ok(None) => Ok(plan),
            Err(e) => {
                warn!(
                    "JoinReorder: Optimization failed for region rooted at {} (fallback to children-optimized plan): {}",
                    plan.name(),
                    e
                );
                if children_absorbed == Some(true) {
                    // The joins within it planned no region of their own: each now tries one.
                    self.optimize_regions(original, options, statistics, grouping, None)
                } else {
                    Ok(plan)
                }
            }
        }
    }

    /// Attempt to optimize a reorderable region rooted at `plan`.
    /// Returns Ok(Some(new_plan)) if a region was optimized and replaced.
    /// Returns Ok(None) if no reorderable region is rooted at this node (or it is too small).
    fn try_optimize_region(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        options: &JoinReorderOptions,
        statistics: &SessionStatistics<'_>,
        grouping: Option<&Grouping>,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        // Attempt to build a query graph starting from the current node.
        // The GraphBuilder will traverse downwards to find a complete reorderable region.
        let mut graph_builder = GraphBuilder::new(options.clone())
            .with_statistics_registry(statistics.registry().cloned());
        let Some((query_graph, target_column_map)) = graph_builder.build(plan.clone())? else {
            return Ok(None);
        };

        // Only optimize if it has more than 2 relations.
        if query_graph.relation_count() <= 2 {
            return Ok(None);
        }

        trace!(
            "JoinReorder: Found reorderable region. Graph has {} relations and {} edges.",
            query_graph.relation_count(),
            query_graph.edges.len()
        );

        let region_grouping = grouping
            .map(|grouping| region_grouping(grouping, &target_column_map, statistics))
            .transpose()?
            .flatten();
        let mut enumerator =
            PlanEnumerator::new(query_graph, options.clone()).with_grouping(region_grouping);
        // Unit tests that count enumeration steps need a fresh search. Tests of the memo
        // pass a key to solve_region explicitly.
        let key = if cfg!(test) {
            None
        } else {
            enumerator.memo_key()
        };
        debug!(
            "JoinReorder: region of {} relations, memo key {key:?}",
            enumerator.query_graph.relation_count()
        );
        let (enumerator, best_plan) = match key.and_then(|key| enumerator.recall(key)) {
            Some(best) => (enumerator, best),
            None => {
                let (enumerator, best) = self.solve_region(enumerator, key, options)?;
                if let Some(key) = key {
                    enumerator.remember(key, &best);
                }
                (enumerator, best)
            }
        };

        trace!(
            "JoinReorder: Optimal plan found with cost {:.2} and estimated cardinality {:.2}. Reconstructing plan.",
            best_plan.cost, best_plan.cardinality
        );
        trace!("JoinReorder: Optimal DPPlan structure:\n{:#?}", best_plan);

        let mut reconstructor =
            PlanReconstructor::new(&enumerator.dp_table, &enumerator.query_graph);
        reconstructor.validate_reconstruction_plan(&best_plan)?;
        // Pre-compute required output columns for each join subtree based on the original
        // region-root output columns. This keeps intermediate join outputs narrow, helping avoid
        // plan-shape regressions when we see through projection nodes while building the query
        // graph.
        reconstructor.prepare_required_output_columns(&best_plan, &target_column_map)?;
        let (join_tree, final_map) = reconstructor.reconstruct(&best_plan)?;

        trace!(
            "JoinReorder: Reconstructed join tree (before final projection):\n{}",
            displayable(join_tree.as_ref()).indent(true)
        );
        // The modes chosen above rest on the enumerator's estimates; the session's estimates of
        // the same joins are what every other rule sees.
        if log::log_enabled!(log::Level::Debug) || self.estimates.is_some() {
            let mut estimates = vec![];
            for (set, join) in reconstructor.joins() {
                let Some(planned) = enumerator.dp_table.get(&set) else {
                    continue;
                };
                let estimate = JoinEstimate {
                    relations: set.cardinality(),
                    reorder_rows: planned.cardinality,
                    session_rows: statistics.estimates().rows(join),
                    pairs: planned.output_statistics().pairs(),
                };
                debug!("JoinReorder: {:?} join: {estimate:?}", planned.mode);
                estimates.push(estimate);
            }
            if let Some(sink) = &self.estimates
                && let Ok(mut sink) = sink.lock()
            {
                sink.extend(estimates);
            }
        }

        // Preserve original output column names from the region root
        let target_names: Vec<String> = (0..plan.schema().fields().len())
            .map(|i| plan.schema().field(i).name().clone())
            .collect();

        let final_plan =
            self.build_final_projection(join_tree, &final_map, &target_column_map, &target_names)?;

        trace!("JoinReorder: Optimization successful at current level. Returning new plan.");
        trace!(
            "JoinReorder: Optimized plan:\n{}",
            displayable(final_plan.as_ref()).indent(true)
        );

        Ok(Some(final_plan))
    }

    /// The best join order of `enumerator`'s graph: enumerated, then held to the one planned
    /// without observed joins where that must be kept.
    fn solve_region(
        &self,
        mut enumerator: PlanEnumerator,
        key: Option<memo::Key>,
        options: &JoinReorderOptions,
    ) -> Result<(PlanEnumerator, Arc<DPPlan>)> {
        // A query planned without observed joins asks for the very order we compare against.
        // Reuse it when the graph and scan estimates match. On a miss a twin costs each pair
        // in the same enumeration with the estimates of joins alone.
        let baseline_key = key.map(memo::Key::without_observed_joins);
        let mut baseline = None;
        if enumerator.uses_history() {
            let mut twin = enumerator.without_observed_joins();
            if let Some(plan) = baseline_key.and_then(|key| twin.recall(key)) {
                baseline = Some((twin, plan));
            } else {
                enumerator = enumerator.with_twin(twin);
            }
        }
        let best_plan = self.enumerate_region(&mut enumerator)?;
        if let Some(twin) = enumerator.take_twin() {
            // Only a complete order can be reused. If enumeration stopped early, plan the
            // baseline independently, with the same greedy fallback as a standalone search.
            let (twin, plan) = match twin.full_plan() {
                Some(plan) => (twin, plan),
                None => {
                    let mut fresh = enumerator.without_observed_joins();
                    let plan = match fresh.solve_with_status()?.plan {
                        Some(plan) => plan,
                        None => fresh.solve_greedy()?,
                    };
                    (fresh, plan)
                }
            };
            if let Some(key) = baseline_key {
                twin.remember(key, &plan);
            }
            baseline = Some((twin, plan));
        }
        match baseline {
            None => Ok((enumerator, best_plan)),
            Some((baseline, plan)) => {
                Self::keep_baseline_order(enumerator, best_plan, baseline, plan, options)
            }
        }
    }

    /// Search a region, recording whether the search had to fall back to greedy planning.
    fn enumerate_region(&self, enumerator: &mut PlanEnumerator) -> Result<Arc<DPPlan>> {
        let solve_result = enumerator.solve_with_status()?;
        let relation_count = enumerator.query_graph.relation_count();
        let emit_count = solve_result.emit_count;
        Ok(match solve_result.plan {
            Some(plan) => {
                trace!(
                    "JoinReorder: DP optimization completed successfully (status={:?}, emits={})",
                    solve_result.status, emit_count
                );
                self.record_outcome(RegionOutcome {
                    relation_count,
                    emit_count,
                    path: RegionOutcomePath::DpCompleted,
                });
                plan
            }
            None => {
                warn!(
                    "JoinReorder: DP optimization requires fallback (status={:?}, emits={}); using greedy algorithm",
                    solve_result.status, emit_count
                );
                let path = match solve_result.status {
                    JoinReorderStatus::FallbackRequired(
                        JoinReorderFallbackReason::EmitThresholdExceeded,
                    ) => RegionOutcomePath::GreedyFallbackEmitThreshold,
                    JoinReorderStatus::FallbackRequired(
                        JoinReorderFallbackReason::FullPlanMissing,
                    ) => RegionOutcomePath::GreedyFallbackFullPlanMissing,
                    JoinReorderStatus::DpCompleted => {
                        // Defensive: DpCompleted with no plan should not happen, but if it does
                        // we still record a meaningful path label.
                        RegionOutcomePath::GreedyFallbackFullPlanMissing
                    }
                };
                self.record_outcome(RegionOutcome {
                    relation_count,
                    emit_count,
                    path,
                });
                enumerator.solve_greedy()?
            }
        })
    }

    /// Observed joins change a join order freely where the joins of the change are observed or
    /// estimated from their keys. A change may not join on no key what no query observed: such
    /// a join's estimate is a constant, not a model, so the change rests on nothing. With a
    /// switch margin, a change must also be that many times cheaper, by the history's estimates.
    fn keep_baseline_order(
        mut enumerator: PlanEnumerator,
        best: Arc<DPPlan>,
        baseline: PlanEnumerator,
        baseline_plan: Arc<DPPlan>,
        options: &JoinReorderOptions,
    ) -> Result<(PlanEnumerator, Arc<DPPlan>)> {
        let kept: JoinSetSet = PlanEnumerator::joins_of(&baseline_plan, &baseline.dp_table)
            .into_iter()
            .map(|(set, _)| set)
            .collect();
        let guessed = PlanEnumerator::joins_of(&best, &enumerator.dp_table)
            .into_iter()
            .filter(|(set, _)| !kept.contains(set))
            .find(|(set, edges)| enumerator.guessed(*set, edges));
        if let Some((set, _)) = guessed {
            debug!(
                "JoinReorder: keeping the join order planned without observed joins: a change \
                 would join {set:?} on no key, which no query observed"
            );
            return Ok((baseline, baseline_plan));
        }
        let margin = Self::switch_margin(options);
        if margin > 0.0 {
            let costed = enumerator.costed(&baseline_plan, &baseline.dp_table)?;
            if !best.cheaper_by(margin, &costed) {
                debug!(
                    "JoinReorder: keeping the join order planned without observed joins (cost \
                     {:.0} by the history) over one {:.0} that is not {margin} times cheaper",
                    costed.cost, best.cost
                );
                return Ok((baseline, baseline_plan));
            }
        }
        Ok((enumerator, best))
    }

    /// How many times cheaper a join order that observed joins change must be than the one
    /// planned without them; `0` if planning keeps no history.
    fn switch_margin(options: &JoinReorderOptions) -> f64 {
        options
            .history
            .as_ref()
            .map_or(0.0, |history| history.options().switch_margin)
    }

    fn build_final_projection(
        &self,
        input_plan: Arc<dyn ExecutionPlan>,
        final_map: &ColumnMap,
        target_map: &ColumnMap,
        target_names: &[String],
    ) -> Result<Arc<dyn ExecutionPlan>> {
        trace!(
            "build_final_projection: target_map has {} entries, final_map has {} entries",
            target_map.len(),
            final_map.len()
        );
        trace!(
            "build_final_projection: input_plan schema has {} fields",
            input_plan.schema().fields().len()
        );
        let mut projection_exprs: Vec<(Arc<dyn datafusion::physical_expr::PhysicalExpr>, String)> =
            vec![];

        for (output_idx, target_entry) in target_map.iter().enumerate() {
            match target_entry {
                ColumnMapEntry::Stable {
                    relation_id,
                    column_index,
                } => {
                    let stable_target = StableColumn {
                        relation_id: *relation_id,
                        column_index: *column_index,
                        name: "".to_string(), // name will be retrieved from schema
                    };

                    trace!(
                        "build_final_projection: Looking for stable column R{}.C{} (output_idx={})",
                        relation_id, column_index, output_idx
                    );

                    // Find this stable column's position in the final join tree output
                    let physical_idx =
                        find_physical_index(&stable_target, final_map).ok_or_else(|| {
                            trace!("build_final_projection: Failed to find R{}.C{} in final_map", relation_id, column_index);
                            for (i, entry) in final_map.iter().enumerate() {
                                match entry {
                                    ColumnMapEntry::Stable { relation_id: r, column_index: c } => {
                                        trace!("  final_map[{}] = R{}.C{}", i, r, c);
                                    }
                                    ColumnMapEntry::Expression { .. } => {
                                        trace!("  final_map[{}] = Expression", i);
                                    }
                                }
                            }
                            DataFusionError::Internal(format!(
                                "Final projection column not found: relation_id={}, column_index={}, target_map_len={}, final_map_len={}",
                                relation_id, column_index, target_map.len(), final_map.len()
                            ))
                        })?;

                    // Use the input field name for the Column expression
                    let input_name = input_plan.schema().field(physical_idx).name().clone();
                    // Preserve the original output name for this position
                    let output_name = target_names
                        .get(output_idx)
                        .cloned()
                        .unwrap_or_else(|| input_name.clone());
                    // Reference the input by index and name, aliased to the original output
                    // name.
                    projection_exprs.push((
                        Arc::new(Column::new(&input_name, physical_idx)),
                        output_name,
                    ));
                }
                ColumnMapEntry::Expression { expr, input_map } => {
                    let rewritten_expr = Self::rewrite_expr_to_final_map(
                        Arc::clone(expr),
                        input_map,
                        final_map,
                        &input_plan,
                    )?;
                    let output_name = target_names
                        .get(output_idx)
                        .cloned()
                        .unwrap_or_else(|| format!("expr_{}", output_idx));

                    projection_exprs.push((rewritten_expr, output_name));
                }
            }
        }

        Ok(Arc::new(ProjectionExec::try_new(
            projection_exprs,
            input_plan,
        )?))
    }

    fn rewrite_expr_to_final_map(
        expr: Arc<dyn datafusion::physical_expr::PhysicalExpr>,
        input_map: &ColumnMap,
        final_map: &ColumnMap,
        input_plan: &Arc<dyn ExecutionPlan>,
    ) -> Result<Arc<dyn datafusion::physical_expr::PhysicalExpr>> {
        use std::collections::HashMap;

        let mut rewritten_cache: HashMap<usize, Arc<dyn datafusion::physical_expr::PhysicalExpr>> =
            HashMap::new();

        let transformed = expr.transform(|node| {
            if let Some(col) = node.downcast_ref::<Column>() {
                let original_entry = input_map.get(col.index()).ok_or_else(|| {
                    DataFusionError::Internal(format!(
                        "Expression column index {} out of bounds for its input_map (len {})",
                        col.index(),
                        input_map.len()
                    ))
                })?;

                match original_entry {
                    ColumnMapEntry::Stable {
                        relation_id,
                        column_index,
                    } => {
                        let stable_target = StableColumn {
                            relation_id: *relation_id,
                            column_index: *column_index,
                            name: col.name().to_string(),
                        };

                        let new_physical_idx =
                            find_physical_index(&stable_target, final_map).ok_or_else(|| {
                                DataFusionError::Internal(format!(
                                    "Failed to find rewritten physical index for stable column R{}.C{}",
                                    relation_id, column_index
                                ))
                            })?;

                        let new_name = input_plan
                            .schema()
                            .field(new_physical_idx)
                            .name()
                            .to_string();
                        let new_col = Column::new(&new_name, new_physical_idx);
                        return Ok(Transformed::yes(Arc::new(new_col)));
                    }
                    ColumnMapEntry::Expression {
                        expr: nested_expr,
                        input_map: nested_input_map,
                    } => {
                        if let Some(cached) = rewritten_cache.get(&col.index()) {
                            return Ok(Transformed::yes(Arc::clone(cached)));
                        }

                        // Inline the nested derived expression by rewriting it against the
                        // final join schema.
                        let rewritten_nested = Self::rewrite_expr_to_final_map(
                            Arc::clone(nested_expr),
                            nested_input_map,
                            final_map,
                            input_plan,
                        )?;
                        rewritten_cache.insert(col.index(), Arc::clone(&rewritten_nested));
                        return Ok(Transformed::yes(rewritten_nested));
                    }
                }
            }
            Ok(Transformed::no(node))
        })?;

        Ok(transformed.data)
    }
}

/// `grouping`, of the output of a region whose columns `columns` map to its relations, in the
/// region's columns; `None` where it groups by none of them.
fn region_grouping(
    grouping: &Grouping,
    columns: &ColumnMap,
    statistics: &SessionStatistics<'_>,
) -> Result<Option<RegionGrouping>> {
    let Some(aggregate) = grouping.aggregate.downcast_ref::<AggregateExec>() else {
        return Ok(None);
    };
    let region_columns = grouping
        .columns
        .iter()
        .map(|column| match columns.get((*column)?)? {
            ColumnMapEntry::Stable {
                relation_id,
                column_index,
            } => Some((*relation_id, *column_index)),
            ColumnMapEntry::Expression { .. } => None,
        })
        .collect::<Vec<_>>();
    if region_columns.iter().all(Option::is_none) {
        return Ok(None);
    }
    let input = statistics.compute(aggregate.input().as_ref())?;
    let group_by = aggregate.group_expr();
    let distinct = group_by
        .expr()
        .iter()
        .map(|(expr, _)| {
            let column = expr.downcast_ref::<Column>()?;
            input
                .column_statistics
                .get(column.index())?
                .distinct_count
                .get_value()
                .copied()
        })
        .collect();
    Ok(Some(RegionGrouping {
        columns: region_columns,
        distinct,
        sets: group_by.groups().to_vec(),
    }))
}

/// Whether a query graph sees through `plan` to its inputs: an inner hash join or a plain
/// projection.
fn sees_through(plan: &dyn ExecutionPlan) -> bool {
    if let Some(join) = plan.downcast_ref::<HashJoinExec>() {
        return *join.join_type() == JoinType::Inner;
    }
    plan.downcast_ref::<ProjectionExec>()
        .is_some_and(is_trivial_projection)
}

/// The relations of the region rooted at `plan` if it is built whole: the leaves below the
/// inner joins and plain projections it sees through.
fn region_size(plan: &dyn ExecutionPlan) -> usize {
    if sees_through(plan) {
        plan.children()
            .into_iter()
            .map(|child| region_size(child.as_ref()))
            .sum()
    } else {
        1
    }
}

/// The physical index of `stable_col` in `map`, if it is there.
fn find_physical_index(stable_col: &StableColumn, map: &ColumnMap) -> Option<usize> {
    map.iter().position(|entry| match entry {
        ColumnMapEntry::Stable {
            relation_id,
            column_index,
        } => relation_id == &stable_col.relation_id && column_index == &stable_col.column_index,
        _ => false,
    })
}

/// Copies the keys of selective dimension joins below the aggregations and semi joins that the
/// join reorder does not reorder across (see [`early_filter`]). It runs before join selection,
/// which gives the semi joins it adds their modes, and so before the join reorder, which then
/// sees the statistics of the reduced inputs.
#[derive(Debug, Default)]
pub struct EarlySemiJoinReduction {
    options: JoinReorderOptions,
}

impl EarlySemiJoinReduction {
    pub fn new(options: JoinReorderOptions) -> Self {
        Self { options }
    }
}

impl PhysicalOptimizerRule for EarlySemiJoinReduction {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.optimize_with_context(plan, &ConfigOnlyContext::new(config))
    }

    fn optimize_with_context(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        context: &dyn PhysicalOptimizerContext,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if !plan.exists(|node| Ok(node.is::<HashJoinExec>()))? {
            return Ok(plan);
        }
        let statistics = session_statistics(context);
        early_filter::propagate(
            plan,
            context.config_options(),
            &self.options,
            statistics.estimates(),
        )
    }

    fn name(&self) -> &str {
        "EarlySemiJoinReduction"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

impl Debug for JoinReorder {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "JoinReorder")
    }
}

#[cfg(test)]
mod tests;
