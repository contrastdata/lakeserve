//! Grouping rows once, after their exchange, where partial aggregations have been seen to reduce
//! hardly anything.
//!
//! A grouping over workers aggregates twice: each worker reduces its rows to the groups it saw,
//! and the worker that owns a group merges its states. Where most rows are a group of their own
//! the first aggregation only looks up every row, and turns it into states that are often wider
//! than the row was. Whether that is so is not known from the columns' statistics, whose
//! estimates for several keys, or for filtered rows, are guesses. It is known once the same
//! grouping has run: the history keeps the groups it made and the rows it read.

use std::sync::Arc;

use datafusion::common::Result;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::AggregateExec;
use lakeserve_common_datafusion::history::{
    CardinalityHistory, Feedback, describe, history_hidden,
};

use super::join_distribution::row_width;

/// The groups per row from which on rows are exchanged and grouped once. Each worker's partial
/// aggregation outputs at least this share of its rows. The rest may all have one key, whose rows
/// go to one partition where a partial aggregation would have absorbed them: this bounds them to a
/// quarter. Near half, few groupings gained anyway.
const MIN_GROUPS_PER_ROW: f64 = 0.75;

/// `plan` with each partial and final aggregation of which `history` knows that it makes at least
/// [`MIN_GROUPS_PER_ROW`] groups of a row as one aggregation of the exchanged rows.
pub(super) fn group_once(
    plan: Arc<dyn ExecutionPlan>,
    history: &CardinalityHistory,
) -> Result<Arc<dyn ExecutionPlan>> {
    if history_hidden() {
        return Ok(plan);
    }
    let plan = plan.transform_up(|node| {
        let once = match node.downcast_ref::<AggregateExec>() {
            Some(grouping) => match grouping.over_exchanged_rows()? {
                // A long string that is only counted is a much wider row than its state.
                Some(once) => (row_width(&once.input().schema())
                    <= row_width(&grouping.input().schema())
                    && groups_per_row(&once, history)
                        .is_some_and(|share| share >= MIN_GROUPS_PER_ROW))
                .then_some(once),
                None => None,
            },
            None => None,
        };
        Ok(match once {
            Some(once) => Transformed::yes(Arc::new(once) as _),
            None => Transformed::no(node),
        })
    })?;
    Ok(plan.data)
}

/// The groups that `grouping`, a single aggregation, was observed to make of each row.
fn groups_per_row(grouping: &AggregateExec, history: &CardinalityHistory) -> Option<f64> {
    let known = |plan: &dyn ExecutionPlan| {
        let description = describe(plan)?;
        match history.lookup(description.key(), &description.tables())? {
            Feedback::Exact(rows) => Some(rows),
            Feedback::AtLeast(_) => None,
        }
    };
    let rows = known(grouping.input().as_ref()).filter(|rows| *rows > 0.0)?;
    let share = known(grouping)? / rows;
    log::debug!("history: a grouping of {rows} rows makes {share:.3} groups of each");
    Some(share)
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch, StringArray};
    use datafusion::execution::TaskContext;
    use datafusion::functions_aggregate::count::count_udaf;
    use datafusion::physical_expr::aggregate::AggregateExprBuilder;
    use datafusion::physical_expr::expressions::col;
    use datafusion::physical_plan::aggregates::{AggregateMode, PhysicalGroupBy};
    use datafusion::physical_plan::execution_plan::reset_plan_states;
    use datafusion::physical_plan::repartition::RepartitionExec;
    use datafusion::physical_plan::{Partitioning, collect};
    use lakeserve_common_datafusion::history::{HistoryOptions, observe};

    use super::*;
    use crate::reports::tests::scan_of;

    /// `SELECT k, count(counted) FROM t GROUP BY k` over 10,000 rows of `groups` groups.
    fn grouping(groups: i64, counted: &str) -> (tempfile::TempDir, Arc<dyn ExecutionPlan>) {
        let keys = (0..10_000).map(|row| row % groups);
        let columns: [(&str, ArrayRef); 2] = [
            ("k", Arc::new(Int64Array::from_iter_values(keys.clone()))),
            match counted {
                "text" => (
                    "text",
                    Arc::new(StringArray::from_iter_values(keys.map(|k| k.to_string()))),
                ),
                _ => ("number", Arc::new(Int64Array::from_iter_values(keys))),
            },
        ];
        let dir = tempfile::tempdir().unwrap();
        let scan = scan_of(
            dir.path(),
            "t",
            &RecordBatch::try_from_iter(columns).unwrap(),
        );
        let schema = scan.schema();
        let count = AggregateExprBuilder::new(count_udaf(), vec![col(counted, &schema).unwrap()])
            .schema(Arc::clone(&schema))
            .alias("n")
            .build()
            .unwrap();
        let k = col("k", &schema).unwrap();
        let aggregate = |mode, input| {
            let keys = PhysicalGroupBy::new_single(vec![(Arc::clone(&k), "k".to_string())]);
            let count = vec![Arc::new(count.clone())];
            let schema = Arc::clone(&schema);
            Arc::new(AggregateExec::try_new(mode, keys, count, vec![None], input, schema).unwrap())
        };
        let partial = aggregate(AggregateMode::Partial, scan);
        let by = Partitioning::Hash(vec![Arc::clone(&k)], 2);
        let exchange = Arc::new(RepartitionExec::try_new(partial, by).unwrap());
        (dir, aggregate(AggregateMode::FinalPartitioned, exchange))
    }

    fn history() -> CardinalityHistory {
        CardinalityHistory::new(HistoryOptions {
            size_limit: 1 << 20,
            max_drift: 0.2,
            switch_margin: 2.0,
            join_reorder: true,
            validate_plans: false,
        })
    }

    fn mode(plan: &Arc<dyn ExecutionPlan>) -> AggregateMode {
        *plan.downcast_ref::<AggregateExec>().unwrap().mode()
    }

    async fn rows(plan: &Arc<dyn ExecutionPlan>) -> usize {
        let batches = collect(Arc::clone(plan), Arc::new(TaskContext::default())).await;
        batches.unwrap().iter().map(RecordBatch::num_rows).sum()
    }

    #[tokio::test]
    async fn rows_are_grouped_once_where_most_were_a_group() {
        for (groups, counted, once) in [
            (9_000, "number", true),
            (6_000, "number", false),
            (10, "number", false),
            // The states are narrower than the rows.
            (9_000, "text", false),
        ] {
            let what = format!("{groups} groups that count {counted}");
            let history = history();
            let (_dir, plan) = grouping(groups, counted);
            // Nothing is known of the grouping before it ran.
            let first = group_once(Arc::clone(&plan), &history).unwrap();
            assert_eq!(mode(&first), AggregateMode::FinalPartitioned, "{what}");
            assert_eq!(rows(&first).await, groups as usize, "{what}");
            history.record(observe(&first));

            let expected = match once {
                true => AggregateMode::SinglePartitioned,
                false => AggregateMode::FinalPartitioned,
            };
            let second = group_once(plan, &history).unwrap();
            // It reads the files of the first run again.
            let second = reset_plan_states(second).unwrap();
            assert_eq!(mode(&second), expected, "{what}");
            assert_eq!(second.schema(), first.schema(), "{what}");
            assert_eq!(rows(&second).await, groups as usize, "{what}");
            // What it observes keeps the choice.
            history.record(observe(&second));
            let third = group_once(first, &history).unwrap();
            assert_eq!(mode(&third), expected, "{what}");
        }
    }
}
