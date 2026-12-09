use crate::join_reorder::JoinReorderOptions;
use crate::join_reorder::dp_plan::{DPPlan, Stream};

/// A dynamic filter that the build side of a join applies to a relation of its probe side.
#[derive(Debug, Clone, Copy)]
pub struct ProbeFilter {
    /// The relation whose scan the filter runs in.
    pub relation: usize,
    /// The fraction of the relation's rows that the filter keeps.
    pub kept: f64,
    /// The rows of the relation that reach the filter, which it looks up.
    pub rows: f64,
}

/// Cost model for evaluating the quality of a join plan.
///
/// `HashJoinExec` builds its hash table from the left input and probes with the right input.
/// The join-output term preserves the previous Cmout behavior, while build/probe terms let DP
/// choose the physical child order that best matches execution cost. Each term counts the size
/// of its rows, by their number and their width.
pub struct CostModel {
    build_side_weight: f64,
    probe_side_weight: f64,
    filter_lookup_weight: f64,
    output_weight: f64,
    row_count_weight: f64,
    network_weight: f64,
    broadcast_bytes: f64,
    broadcast_rows: f64,
    /// The mean bytes of a row of the query's relations, if their statistics tell it.
    row_width: Option<f64>,
}

impl CostModel {
    pub fn new(options: &JoinReorderOptions, row_width: Option<f64>) -> Self {
        Self {
            build_side_weight: options.build_side_weight,
            probe_side_weight: options.probe_side_weight,
            filter_lookup_weight: options.filter_lookup_weight,
            output_weight: options.output_weight,
            row_count_weight: options.row_count_weight,
            network_weight: options.network_weight,
            broadcast_bytes: options.broadcast_bytes as f64,
            broadcast_rows: options.broadcast_rows as f64,
            row_width,
        }
    }

    /// Calculate the total cost of a new plan after joining two subplans.
    pub fn compute_cost(
        &self,
        left_plan: &DPPlan,
        right_plan: &DPPlan,
        new_cardinality: f64,
    ) -> f64 {
        self.join(left_plan, right_plan, new_cardinality, None).0
    }

    /// The cost of joining `build` and `probe` into `cardinality` rows, and its streams (see
    /// [`DPPlan::streams`]), where the build's dynamic filter keeps `filter`'s fraction of the
    /// rows of a relation of the probe side.
    ///
    /// The filter runs in that relation's scan, before the probe side's joins and exchanges: the
    /// probe side's intermediate results that stream its rows, and the rows the join probes and
    /// moves, shrink with it, as bitvector-aware optimization costs them (Ding et al., "Bitvector-
    /// aware query optimization for decision support queries", SIGMOD 2020).
    pub fn join(
        &self,
        build: &DPPlan,
        probe: &DPPlan,
        cardinality: f64,
        filter: Option<ProbeFilter>,
    ) -> (f64, Vec<Stream>) {
        let kept = filter.map_or(1.0, |filter| filter.kept.clamp(0.0, 1.0));
        let filtered = filter.map_or(0.0, |filter| probe.share(filter.relation));
        let probe_cost = (probe.cost - filtered * (1.0 - kept)).max(0.0);
        // The filter looks up each row of the relation that reaches it, in the scan or, where it
        // does not pay there, in its join: the rows that the filters of the joins below keep.
        // The more selective filters thus go below, as predicates of equal cost are ordered by
        // their selectivity (Hellerstein and Stonebraker, "Predicate migration", SIGMOD 1993).
        let lookups = filter.map_or(0.0, |filter| filter.rows * self.filter_lookup_weight);
        let output = self.size(cardinality, build.width + probe.width) * self.output_weight;
        let build_size = self.size(build.cardinality, build.width);
        let probe_size = self.size(probe.cardinality * kept, probe.width);
        // A join with a build side small enough to broadcast moves only that side; any other
        // join moves both inputs, as Trino's join reorder counts the network cost of a join.
        let build_terms = build_size * (self.build_side_weight + self.network_weight);
        let probe_terms = probe_size
            * (self.probe_side_weight
                + if self.broadcasts(build) {
                    0.0
                } else {
                    self.network_weight
                });
        let cost = build.cost + probe_cost + output + build_terms + probe_terms + lookups;
        // The shares of a probe side come from the intermediate results along its probe path, and
        // a relation's share counts those after the relation joined it: of two relations of the
        // probe side, the share of the one joined later is part of the other's. The filtered rows
        // thus shrink the smaller of a relation's share and the filtered relation's, which keeps
        // the cost of builds along the path out of the share a later filter takes from.
        //
        // Only the rows of the probe side stream through the join: a later filter on a relation
        // of the build side leaves the build's size, by which join selection orders the inputs,
        // as estimated.
        let streams = probe
            .join_set
            .iter()
            .map(|relation| {
                let share = probe.share(relation);
                let filtered_here = filter.is_some_and(|filter| filter.relation == relation);
                Stream {
                    relation,
                    share: share - share.min(filtered) * (1.0 - kept) + probe_terms + output,
                    kept: probe.kept(relation) * if filtered_here { kept } else { 1.0 },
                }
            })
            .collect();
        (cost, streams)
    }

    /// Whether join selection broadcasts `build`: by its bytes, if the relations' widths tell
    /// them, and else by its rows.
    fn broadcasts(&self, build: &DPPlan) -> bool {
        match self.row_width {
            Some(row_width) => build.cardinality * build.width * row_width < self.broadcast_bytes,
            None => build.cardinality < self.broadcast_rows,
        }
    }

    /// The size of `rows` rows of a relative `width`, blending their count and their bytes as
    /// Spark's join reorder does: rows that carry wider columns cost more to hash, probe and move.
    fn size(&self, rows: f64, width: f64) -> f64 {
        rows * (self.row_count_weight + (1.0 - self.row_count_weight) * width)
    }
}

impl Default for CostModel {
    fn default() -> Self {
        Self::new(&JoinReorderOptions::default(), None)
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn test_cost_model_creation() {
        let _model = CostModel::new(&JoinReorderOptions::default(), Some(64.0));
        let _default_model = CostModel::default();
    }

    #[test]
    fn test_compute_cost() {
        let model = CostModel::default();

        let left_plan = DPPlan::new_leaf(0, 1000.0).unwrap();
        let right_plan = DPPlan::new_leaf(1, 2000.0).unwrap();

        let cost = model.compute_cost(&left_plan, &right_plan, 500.0);

        // Cost = output + build + probe + moved = 500 * 1.3 + 1000 + 200 + 1000 = 2850: the
        // output rows carry the columns of both relations, and the build side is broadcast.
        assert_eq!(cost, 2850.0);
    }

    #[test]
    fn test_compute_cost_with_existing_costs() {
        let model = CostModel::default();

        let mut left_plan = DPPlan::new_leaf(0, 1000.0).unwrap();
        left_plan.cost = 100.0;

        let mut right_plan = DPPlan::new_leaf(1, 2000.0).unwrap();
        right_plan.cost = 200.0;

        let cost = model.compute_cost(&left_plan, &right_plan, 500.0);

        // Cost = child costs + output + build + probe + moved = 100 + 200 + 650 + 1000 + 200 + 1000
        assert_eq!(cost, 3150.0);
    }

    #[test]
    fn test_wider_rows_cost_more() {
        let model = CostModel::default();
        let narrow = DPPlan::new_leaf(0, 1000.0).unwrap();
        let wide = DPPlan::new_leaf(1, 1000.0).unwrap().with_width(2.0);
        let probe = DPPlan::new_leaf(2, 2000.0).unwrap();

        // Builds of as many rows: the wider one costs 1000 * (0.7 + 0.3 * 2) = 1300 to build and
        // to move, and its output 500 * (0.7 + 0.3 * 3) = 800.
        assert_eq!(model.compute_cost(&narrow, &probe, 500.0), 2850.0);
        assert_eq!(model.compute_cost(&wide, &probe, 500.0), 3600.0);
    }

    #[test]
    fn dynamic_filters_shrink_the_rows_their_probe_side_streams() {
        let model = CostModel::default();
        let dates = DPPlan::new_leaf(0, 100.0).unwrap();
        let sales = DPPlan::new_leaf(1, 1_000_000.0).unwrap();
        let items = DPPlan::new_leaf(2, 1000.0).unwrap();
        let filter = |relation, kept| {
            Some(ProbeFilter {
                relation,
                kept,
                rows: 0.0,
            })
        };

        // Sales joined with their items: the items probe every sale, and the sales stream
        // through the join.
        let (cost, streams) = model.join(&items, &sales, 1_000_000.0, None);
        let sold = DPPlan::new_join(items.join_set, sales.join_set, vec![0], cost, 1_000_000.0)
            .with_width(2.0)
            .with_streams(streams);
        assert_eq!(sold.share(1), cost - 2000.0);
        assert_eq!(sold.share(2), 0.0);

        // A tenth of the sales on the dates of the build: the join of the dates probes a tenth of
        // them, and the join of the items below takes a tenth of what it spent on them.
        let unfiltered = model.join(&dates, &sold, 100_000.0, None).0;
        let filtered = model.join(&dates, &sold, 100_000.0, filter(1, 0.1)).0;
        let probed = 1_000_000.0 * 0.9 * (0.7 + 0.3 * 2.0) * 0.1;
        assert!((unfiltered - filtered - sold.share(1) * 0.9 - probed).abs() < 1e-6);

        // On a relation of the build side of the join below, it saves the join's probe only:
        // join selection sizes that build by its estimate.
        let filtered = model.join(&dates, &sold, 100_000.0, filter(2, 0.1)).0;
        assert!((unfiltered - filtered - probed).abs() < 1e-6);

        // The dates keep a tenth of the sales and the items below them a tenth of that: the items
        // take a tenth of what the sales still cost, not of what building the items cost.
        let (cost, streams) = model.join(&dates, &sold, 100_000.0, filter(1, 0.1));
        let dated = DPPlan::new_join(dates.join_set, sold.join_set, vec![1], cost, 100_000.0)
            .with_width(3.0)
            .with_streams(streams);
        let output = 100_000.0 * (0.7 + 0.3 * 3.0);
        let streamed = sold.share(1) * 0.1 + probed / 9.0 + output;
        assert!((dated.share(1) - streamed).abs() < 1e-6);
        assert!((dated.share(2) - probed / 9.0 - output).abs() < 1e-6);
        assert_eq!((dated.kept(1), dated.kept(2)), (0.1, 1.0));
    }

    #[test]
    fn the_more_selective_dynamic_filter_runs_first() {
        let model = CostModel::default();
        let sales = DPPlan::new_leaf(0, 1_000_000.0).unwrap();
        let stores = DPPlan::new_leaf(1, 10.0).unwrap();
        let dates = DPPlan::new_leaf(2, 10.0).unwrap();

        // The filter of each join looks up the sales that the filters below it keep.
        let cost = |first: &DPPlan, first_kept: f64, second: &DPPlan, second_kept: f64| {
            let filter = |plan: &DPPlan, kept| {
                Some(ProbeFilter {
                    relation: 0,
                    kept,
                    rows: 1_000_000.0 * plan.kept(0),
                })
            };
            let rows = 1_000_000.0 * first_kept;
            let (cost, streams) = model.join(first, &sales, rows, filter(&sales, first_kept));
            let below = DPPlan::new_join(first.join_set, sales.join_set, vec![0], cost, rows)
                .with_width(2.0)
                .with_streams(streams);
            let rows = rows * second_kept;
            model
                .join(second, &below, rows, filter(&below, second_kept))
                .0
        };
        assert!(cost(&dates, 0.01, &stores, 0.5) < cost(&stores, 0.5, &dates, 0.01));
    }

    #[test]
    fn test_partitioned_joins_move_both_inputs() {
        // Rows of 64 bytes: a build side of 1,000 rows is broadcast, one of 100,000 is not.
        let model = CostModel::new(&JoinReorderOptions::default(), Some(64.0));
        let probe = DPPlan::new_leaf(0, 1_000_000.0).unwrap();
        let small = DPPlan::new_leaf(1, 1000.0).unwrap();
        let large = DPPlan::new_leaf(2, 100_000.0).unwrap();

        // output 1.3 * 1,000,000 + build + probe 0.1 * 1,000,000 + moved
        assert_eq!(
            model.compute_cost(&small, &probe, 1_000_000.0),
            1_300_000.0 + 1000.0 + 100_000.0 + 1000.0
        );
        assert_eq!(
            model.compute_cost(&large, &probe, 1_000_000.0),
            1_300_000.0 + 100_000.0 + 100_000.0 + 1_100_000.0
        );
    }
}
