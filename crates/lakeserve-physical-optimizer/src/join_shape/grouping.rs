//! What an aggregation above a plan groups the plan's rows by.

use std::sync::Arc;

use datafusion::physical_expr::expressions::Column;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::AggregateExec;
use datafusion::physical_plan::joins::HashJoinExec;

use crate::statistics::source_column;

/// What the nearest aggregation above a plan groups the plan's rows by.
#[derive(Debug, Clone)]
pub(crate) struct Grouping {
    /// For each expression the aggregation groups by, the output column of the plan whose values
    /// it takes, where it is a column that the plan passes on.
    pub columns: Vec<Option<usize>>,
    /// The aggregation.
    pub aggregate: Arc<dyn ExecutionPlan>,
}

impl Grouping {
    /// The grouping of each input of `plan`, whose own is `grouping`: an aggregation's of its
    /// input, and else `grouping` as each input passes the columns on.
    pub fn of_children(
        plan: &Arc<dyn ExecutionPlan>,
        grouping: Option<&Self>,
    ) -> Vec<Option<Self>> {
        let own = plan.downcast_ref::<AggregateExec>().map(|aggregate| Self {
            columns: aggregate
                .group_expr()
                .expr()
                .iter()
                .map(|(expr, _)| expr.downcast_ref::<Column>().map(Column::index))
                .collect(),
            aggregate: Arc::clone(plan),
        });
        plan.children()
            .into_iter()
            .enumerate()
            .map(|(position, child)| match (&own, grouping) {
                (Some(own), _) => (position == 0).then(|| own.clone()),
                (None, Some(grouping)) => Some(grouping.below(plan.as_ref(), child)),
                (None, None) => None,
            })
            .collect()
    }

    /// `self` for the input `child` of `plan`, to which `self` belongs.
    fn below(&self, plan: &dyn ExecutionPlan, child: &Arc<dyn ExecutionPlan>) -> Self {
        let columns = self
            .columns
            .iter()
            .map(|index| {
                source_column(plan, (*index)?)
                    .filter(|(input, _)| Arc::ptr_eq(input, child))
                    .map(|(_, column)| column)
            })
            .collect();
        Self {
            columns,
            aggregate: Arc::clone(&self.aggregate),
        }
    }

    /// The grouping of the build side of `join`, `build`, as the join's keys see it: a column of
    /// its probe side, whose grouping is `probe`, that the join equates with a build key groups
    /// like the key.
    pub fn of_build(
        join: &HashJoinExec,
        build: Option<&Self>,
        probe: Option<&Self>,
    ) -> Option<Self> {
        let mut build = build?.clone();
        let Some(probe) = probe else {
            return Some(build);
        };
        for (build_key, probe_key) in join.on() {
            let (Some(build_key), Some(probe_key)) = (
                build_key.downcast_ref::<Column>(),
                probe_key.downcast_ref::<Column>(),
            ) else {
                continue;
            };
            for (column, probe_column) in build.columns.iter_mut().zip(&probe.columns) {
                if *probe_column == Some(probe_key.index()) {
                    *column = Some(build_key.index());
                }
            }
        }
        Some(build)
    }
}
