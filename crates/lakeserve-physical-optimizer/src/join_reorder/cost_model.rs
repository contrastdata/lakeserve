use crate::join_reorder::JoinReorderOptions;
use crate::join_reorder::dp_plan::DPPlan;

/// Cost model for evaluating the quality of a join plan.
///
/// `HashJoinExec` builds its hash table from the left input and probes with the right input.
/// The join-output term preserves the previous Cmout behavior, while build/probe terms let DP
/// choose the physical child order that best matches execution cost. Each term counts the size
/// of its rows, by their number and their width.
pub struct CostModel {
    build_side_weight: f64,
    probe_side_weight: f64,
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
        let output = self.size(new_cardinality, left_plan.width + right_plan.width);
        let build = self.size(left_plan.cardinality, left_plan.width);
        let probe = self.size(right_plan.cardinality, right_plan.width);
        // A join with a build side small enough to broadcast moves only that side; any other
        // join moves both inputs, as Trino's join reorder counts the network cost of a join.
        let moved = if self.broadcasts(left_plan) {
            build
        } else {
            build + probe
        };
        left_plan.cost
            + right_plan.cost
            + (output * self.output_weight)
            + (build * self.build_side_weight)
            + (probe * self.probe_side_weight)
            + (moved * self.network_weight)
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
