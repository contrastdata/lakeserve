//! Whether the joins of a final plan have the shapes that were decided for them.
//!
//! The join reorder costs each join in the shape it gives it, so a rule that later changes a
//! join's build side or mode runs a plan the reorder did not cost. [`disagreements`] compares the
//! shapes of a plan's hash joins once their modes are decided with those of the final plan, as
//! plan stability tests compare the join orders and distributions of a benchmark's plans (Spark's
//! `PlanStabilitySuite`, Trino's `BaseCostBasedPlanTest`).
//!
//! A join is known by the leaves it joins (see [`describe`]), which later rules keep as they add
//! exchanges, push filters into scans or narrow projections.

use std::sync::Arc;

use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::error::Result;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use lakeserve_common_datafusion::history::{JoinKey, describe};

/// The shape of a hash join: the leaves of its build and probe sides, by their keys, and its mode.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JoinShape {
    pub build: Vec<JoinKey>,
    pub probe: Vec<JoinKey>,
    pub mode: PartitionMode,
}

impl JoinShape {
    /// The leaves the join joins, of either side: what a join of another plan joins if it is the
    /// same join.
    fn joined(&self) -> Vec<JoinKey> {
        let mut joined = [self.build.as_slice(), self.probe.as_slice()].concat();
        joined.sort();
        joined
    }
}

/// A join whose shape in a final plan is not the shape decided for it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Disagreement {
    pub decided: JoinShape,
    pub run: JoinShape,
}

/// The shapes of the hash joins of `plan` whose sides it describes.
pub fn join_shapes(plan: &Arc<dyn ExecutionPlan>) -> Result<Vec<JoinShape>> {
    let mut shapes = vec![];
    plan.apply(|node| {
        if let Some(join) = node.downcast_ref::<HashJoinExec>() {
            let leaves = |side: &Arc<dyn ExecutionPlan>| {
                describe(side.as_ref()).map(|description| {
                    let mut keys = description.leaf_keys();
                    keys.sort();
                    keys
                })
            };
            if let (Some(build), Some(probe)) = (leaves(join.left()), leaves(join.right())) {
                shapes.push(JoinShape {
                    build,
                    probe,
                    mode: *join.partition_mode(),
                });
            }
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(shapes)
}

/// The joins of `decided`, the shapes of a plan's joins once their modes are decided, that `run`,
/// those of the final plan, joins in another shape: with the other side building, or in another
/// mode. A join the final plan does not have is no disagreement, nor is one of leaves that another
/// join of either plan also joins, which the leaves do not tell apart.
pub fn disagreements(decided: &[JoinShape], run: &[JoinShape]) -> Vec<Disagreement> {
    fn joining<'a>(shapes: &'a [JoinShape], joined: &[JoinKey]) -> Vec<&'a JoinShape> {
        shapes
            .iter()
            .filter(|shape| shape.joined() == joined)
            .collect()
    }
    decided
        .iter()
        .filter_map(|shape| {
            let joined = shape.joined();
            let ran = joining(run, &joined);
            let ([_], [ran]) = (joining(decided, &joined).as_slice(), ran.as_slice()) else {
                return None;
            };
            (*ran != shape).then(|| Disagreement {
                decided: shape.clone(),
                run: (*ran).clone(),
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn shape(build: &[u64], probe: &[u64], mode: PartitionMode) -> JoinShape {
        JoinShape {
            build: build.iter().copied().map(JoinKey).collect(),
            probe: probe.iter().copied().map(JoinKey).collect(),
            mode,
        }
    }

    #[test]
    fn a_swapped_build_or_another_mode_disagrees() {
        let decided = [
            shape(&[1], &[2], PartitionMode::CollectLeft),
            shape(&[3], &[1, 2], PartitionMode::Partitioned),
            shape(&[4], &[5], PartitionMode::Partitioned),
        ];
        let run = [
            shape(&[2], &[1], PartitionMode::CollectLeft),
            shape(&[3], &[1, 2], PartitionMode::CollectLeft),
        ];
        let found = disagreements(&decided, &run);
        assert_eq!(found.len(), 2);
        assert_eq!(found[0].run, run[0]);
        assert_eq!(found[1].decided, decided[1]);
        assert!(disagreements(&decided, &decided).is_empty());
    }
}
