use std::sync::Arc;

use datafusion::error::Result;
use datafusion::physical_plan::joins::PartitionMode;

use crate::join_reorder::cardinality_estimator::SetStatistics;
use crate::join_reorder::join_set::JoinSet;

/// An entry in the DP table representing a join subplan.
#[derive(Debug, Clone)]
pub struct DPPlan {
    /// The set of relations contained in this plan.
    pub join_set: JoinSet,
    /// The estimated cost of this plan.
    pub cost: f64,
    /// The estimated output cardinality of this plan.
    pub cardinality: f64,
    /// The width of its rows, relative to the mean width of the query's relations: the sum of
    /// its relations' widths, as its rows carry their columns.
    pub width: f64,
    /// How this plan was constructed.
    pub plan_type: PlanType,
    /// The relations whose rows stream through its joins, as their probe sides.
    pub streams: Vec<Stream>,
    /// The mode of the hash join at its root, which the reorder decides and costs (see
    /// [`crate::join_shape`]); `None` for a leaf.
    pub mode: Option<PartitionMode>,
    /// The statistics of its output, from which those of the joins above it are estimated; of
    /// `cardinality` rows and no known columns if `None`.
    pub statistics: Option<Arc<SetStatistics>>,
}

/// A relation whose rows stream through the joins of a plan, as their probe sides.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Stream {
    pub relation: usize,
    /// The part of the plan's cost that its joins spend on rows of the relation: the terms of
    /// the intermediate results that stream them, which fewer of its rows shrink in proportion.
    pub share: f64,
    /// The fraction of the relation's rows that the dynamic filters of the plan's joins keep.
    pub kept: f64,
    /// The share of the relation's scan that the dynamic filters of the plan's joins leave it
    /// to read: the files and row groups whose bounds they do not rule out.
    pub read: f64,
    /// The cost of reading the relation's whole scan, where a filter of the plan prices what it
    /// rules out of it (see [`crate::join_reorder::cost_model::CostModel::scan`]); else 0.
    pub scan: f64,
}

impl DPPlan {
    /// Creates a leaf node plan (single relation).
    pub fn new_leaf(relation_id: usize, cardinality: f64) -> Result<Self> {
        Ok(Self {
            join_set: JoinSet::new_singleton(relation_id)?,
            cost: 0.0, // Leaf nodes have zero join cost
            cardinality,
            width: 1.0,
            plan_type: PlanType::Leaf { relation_id },
            streams: vec![],
            mode: None,
            statistics: None,
        })
    }

    /// Creates a join node plan.
    pub fn new_join(
        left_set: JoinSet,
        right_set: JoinSet,
        edge_indices: Vec<usize>,
        cost: f64,
        cardinality: f64,
    ) -> Self {
        Self {
            join_set: left_set.union(&right_set),
            cost,
            cardinality,
            width: 1.0,
            plan_type: PlanType::Join {
                left_set,
                right_set,
                edge_indices,
            },
            streams: vec![],
            mode: None,
            statistics: None,
        }
    }

    pub fn with_statistics(mut self, statistics: Arc<SetStatistics>) -> Self {
        self.statistics = Some(statistics);
        self
    }

    /// The rows its output is expected to hold, which the reorder costs it by (see
    /// [`SetStatistics::expected`]); its cardinality where it has no statistics.
    pub fn expected(&self) -> f64 {
        self.statistics
            .as_ref()
            .map_or(self.cardinality, |statistics| statistics.expected())
    }

    /// The statistics of its output.
    pub fn output_statistics(&self) -> Arc<SetStatistics> {
        self.statistics
            .clone()
            .unwrap_or_else(|| Arc::new(SetStatistics::of_rows(self.cardinality)))
    }

    pub fn with_mode(mut self, mode: PartitionMode) -> Self {
        self.mode = Some(mode);
        self
    }

    pub fn with_streams(mut self, streams: Vec<Stream>) -> Self {
        self.streams = streams;
        self
    }

    fn stream(&self, relation: usize) -> Option<&Stream> {
        self.streams
            .iter()
            .find(|stream| stream.relation == relation)
    }

    /// The part of the cost spent on rows of `relation` (see [`Stream::share`]).
    pub fn share(&self, relation: usize) -> f64 {
        self.stream(relation).map_or(0.0, |stream| stream.share)
    }

    /// The fraction of the rows of `relation` that the plan's dynamic filters keep.
    pub fn kept(&self, relation: usize) -> f64 {
        self.stream(relation).map_or(1.0, |stream| stream.kept)
    }

    /// The share of the scan of `relation` that the plan's dynamic filters leave it to read.
    pub fn read(&self, relation: usize) -> f64 {
        self.stream(relation).map_or(1.0, |stream| stream.read)
    }

    /// The cost of reading the whole scan of `relation`, where a filter of the plan prices it.
    pub fn scan(&self, relation: usize) -> f64 {
        self.stream(relation).map_or(0.0, |stream| stream.scan)
    }

    /// The cost of the scan reads that the plan's dynamic filters rule out, which its cost is
    /// net of: what each join's filter rules out of what the filters below it leave, summed.
    pub fn unread(&self) -> f64 {
        self.streams
            .iter()
            .map(|stream| stream.scan * (1.0 - stream.read))
            .sum()
    }

    /// The cost of the plan's work, without what its filters save of its scans.
    pub fn work(&self) -> f64 {
        self.cost + self.unread()
    }

    /// Whether the plan costs no more than `other` with its own work counted `margin` times. The
    /// margin is for the estimates of the work, which the history changes; what filters save of
    /// scans, by the files' bounds, counts at its value, and may exceed the work.
    pub fn cheaper_by(&self, margin: f64, other: &Self) -> bool {
        self.work() * margin - self.unread() <= other.cost
    }

    pub fn with_width(mut self, width: f64) -> Self {
        self.width = width;
        self
    }

    /// Returns true if this is a leaf plan (single relation).
    #[cfg(test)]
    pub fn is_leaf(&self) -> bool {
        matches!(self.plan_type, PlanType::Leaf { .. })
    }
}

#[derive(Debug, Clone)]
pub enum PlanType {
    /// Leaf node representing a single relation.
    Leaf { relation_id: usize },
    /// Internal node formed by joining two subplans.
    Join {
        /// The relation set of the left subplan.
        left_set: JoinSet,
        /// The relation set of the right subplan.
        right_set: JoinSet,
        /// Edges used to connect left and right subplans (indices in QueryGraph).
        edge_indices: Vec<usize>,
    },
}

impl PlanType {
    /// Returns the left set if this is a Join, None otherwise.
    #[cfg(test)]
    pub fn left_set(&self) -> Option<JoinSet> {
        match self {
            PlanType::Join { left_set, .. } => Some(*left_set),
            PlanType::Leaf { .. } => None,
        }
    }

    /// Returns the right set if this is a Join, None otherwise.
    #[cfg(test)]
    pub fn right_set(&self) -> Option<JoinSet> {
        match self {
            PlanType::Join { right_set, .. } => Some(*right_set),
            PlanType::Leaf { .. } => None,
        }
    }

    /// Returns the edge indices if this is a Join, None otherwise.
    #[cfg(test)]
    pub fn edge_indices(&self) -> Option<&[usize]> {
        match self {
            PlanType::Join { edge_indices, .. } => Some(edge_indices),
            PlanType::Leaf { .. } => None,
        }
    }

    /// Returns the relation ID if this is a Leaf, None otherwise.
    #[cfg(test)]
    pub fn relation_id(&self) -> Option<usize> {
        match self {
            PlanType::Leaf { relation_id } => Some(*relation_id),
            PlanType::Join { .. } => None,
        }
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn test_leaf_plan() {
        let plan = DPPlan::new_leaf(0, 1000.0).unwrap();
        assert!(plan.is_leaf());
        assert_eq!(plan.join_set.cardinality(), 1);
        assert_eq!(plan.cardinality, 1000.0);
        assert_eq!(plan.cost, 0.0); // Leaf nodes have zero join cost

        if let PlanType::Leaf { relation_id } = plan.plan_type {
            assert_eq!(relation_id, 0);
        } else {
            unreachable!("Expected leaf plan type");
        }
    }

    #[test]
    fn test_join_plan() {
        let left_set = JoinSet::new_singleton(0).unwrap();
        let right_set = JoinSet::new_singleton(1).unwrap();
        let edge_indices = vec![0];

        let plan = DPPlan::new_join(left_set, right_set, edge_indices.clone(), 2000.0, 500.0);

        assert!(!plan.is_leaf());
        assert_eq!(plan.join_set.cardinality(), 2);
        assert_eq!(plan.cardinality, 500.0);
        assert_eq!(plan.cost, 2000.0);

        if let PlanType::Join {
            left_set: l,
            right_set: r,
            edge_indices: e,
        } = plan.plan_type
        {
            assert_eq!(l, left_set);
            assert_eq!(r, right_set);
            assert_eq!(e, edge_indices);
        } else {
            unreachable!("Expected join plan type");
        }
    }

    #[test]
    fn test_plan_type_methods() {
        let left_set = JoinSet::new_singleton(0).unwrap();
        let right_set = JoinSet::new_singleton(1).unwrap();
        let join_type = PlanType::Join {
            left_set,
            right_set,
            edge_indices: vec![0],
        };

        assert_eq!(join_type.left_set(), Some(left_set));
        assert_eq!(join_type.right_set(), Some(right_set));
        assert_eq!(join_type.edge_indices(), Some(&[0][..]));
        assert_eq!(join_type.relation_id(), None);

        let leaf_type = PlanType::Leaf { relation_id: 5 };
        assert_eq!(leaf_type.left_set(), None);
        assert_eq!(leaf_type.right_set(), None);
        assert_eq!(leaf_type.edge_indices(), None);
        assert_eq!(leaf_type.relation_id(), Some(5));
    }

    /// A plan of `work` whose filters rule out `unread` of a scan that costs 1,000.
    fn plan_of(work: f64, unread: f64) -> DPPlan {
        let mut plan = DPPlan::new_leaf(0, 1000.0).unwrap();
        plan.cost = work - unread;
        plan.with_streams(vec![Stream {
            relation: 0,
            share: 0.0,
            kept: 1.0,
            read: 1.0 - unread / 1000.0,
            scan: 1000.0,
        }])
    }

    #[test]
    fn a_margin_is_of_the_work_and_not_of_what_filters_save() {
        // Without savings, a plan must be the margin cheaper.
        assert!(plan_of(80.0, 0.0).cheaper_by(1.25, &plan_of(101.0, 0.0)));
        assert!(!plan_of(80.0, 0.0).cheaper_by(1.25, &plan_of(99.0, 0.0)));

        // Savings beyond the work make costs negative, which the margin would lower further:
        // the plan of a tenth less work must still not pass, and that of a third less must.
        let baseline = plan_of(120.0, 500.0);
        assert!(baseline.cost < 0.0);
        assert!(!plan_of(108.0, 500.0).cheaper_by(1.25, &baseline));
        assert!(plan_of(80.0, 500.0).cheaper_by(1.25, &baseline));

        // Savings count at their value on either side: a plan of the same work passes when it
        // saves more of the scan than the margin asks, and one that loses them does not.
        assert!(plan_of(120.0, 540.0).cheaper_by(1.25, &baseline));
        assert!(!plan_of(120.0, 520.0).cheaper_by(1.25, &baseline));
        assert!(!plan_of(80.0, 0.0).cheaper_by(1.25, &baseline));
    }
}
