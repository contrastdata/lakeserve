//! Semi and anti joins pushed below the inner joins above which planning put them, where they
//! reduce an input before the inner joins rather than after, as Spark's
//! `PushLeftSemiLeftAntiThroughJoin` pushes them. A semi join that decorrelates `k IN (SELECT
//! ...)` sits above the joins of the query's `FROM` clause, so every row of the table it filters
//! joins the other tables before the semi join keeps a few of them; join reordering does not move
//! it, as it reorders inner joins only.
//!
//! Unlike Spark's rule, a semi join moves below an inner join only if it then returns fewer rows
//! than the inner join does, the cost of a plan being the rows its joins return, as in the `C_out`
//! cost of join ordering: below a selective inner join, the semi join would probe every row of
//! the input the inner join would have reduced.
//!
//! By the same measure a semi join moves below another that filters the same input, so that
//! several filter it in order of how many rows they keep, the fewest first. Anti joins keep their
//! place: their estimates are the least reliable, and their order decides which builds later
//! runs reuse. Decorrelation
//! stacks them in the order of the query's conditions instead. The order decides more than the
//! rows the upper join probes: a join builds on its input's side when that side is the smaller,
//! and its dynamic filter then reaches the subquery's scans, through an aggregate grouped by the
//! key. `x IN (SELECT k FROM t GROUP BY k HAVING ...)` applied after the other filters of `x`
//! aggregates only the groups of the keys of `x` they kept.

use std::sync::Arc;

use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{JoinSide, JoinType, Result};
use datafusion::config::ConfigOptions;
use datafusion::physical_expr::PhysicalExprRef;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_optimizer::{ConfigOnlyContext, PhysicalOptimizerContext};
use datafusion::physical_plan::joins::HashJoinExec;
use datafusion::physical_plan::joins::utils::{ColumnIndex, JoinFilter};
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion::physical_plan::{ExecutionPlan, replace_children_if_necessary};

use crate::PhysicalOptimizerRule;
use crate::statistics::{SessionStatistics, session_statistics};

#[derive(Debug, Default)]
pub struct PushDownSemiJoins;

impl PhysicalOptimizerRule for PushDownSemiJoins {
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
        let statistics = session_statistics(context);
        if statistics.registry().is_none() {
            return Ok(plan);
        }
        plan.transform_down(|node| {
            let Some(join) = node.downcast_ref::<HashJoinExec>() else {
                return Ok(Transformed::no(node));
            };
            // A limit on the semi join's rows would apply before the inner join below it.
            if join.fetch().is_some() {
                return Ok(Transformed::no(node));
            }
            let Some(semi) = SemiJoin::try_new(join) else {
                return Ok(Transformed::no(node));
            };
            match semi.push(semi.input(), &semi.columns, false, &statistics)? {
                Some(input) => {
                    // The semi join returned its input's columns, or a projection of them.
                    let pushed = match join.projection.as_deref() {
                        Some(projection) => project(input, projection)?,
                        None => input,
                    };
                    Ok(Transformed::yes(pushed))
                }
                None => Ok(Transformed::no(node)),
            }
        })
        .map(|transformed| transformed.data)
    }

    fn name(&self) -> &str {
        "PushDownSemiJoins"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// A semi or anti join, by its input, the side whose rows it returns, and the columns of that
/// input that its keys and filter read. A null-aware anti join, which decorrelates `NOT IN`,
/// returns the same rows below an inner join: none if the subquery returns a null, and otherwise
/// those whose key is not null and not among the subquery's.
struct SemiJoin<'a> {
    join: &'a HashJoinExec,
    side: JoinSide,
    /// The input's columns that the keys and the filter read, in order: the keys', then the
    /// filter's.
    columns: Vec<usize>,
}

impl<'a> SemiJoin<'a> {
    fn try_new(join: &'a HashJoinExec) -> Option<Self> {
        let side = match join.join_type() {
            JoinType::LeftSemi | JoinType::LeftAnti => JoinSide::Left,
            JoinType::RightSemi | JoinType::RightAnti => JoinSide::Right,
            _ => return None,
        };
        let mut columns = join
            .on()
            .iter()
            .map(|(left, right)| {
                let key = match side {
                    JoinSide::Left => left,
                    _ => right,
                };
                key.downcast_ref::<Column>().map(Column::index)
            })
            .collect::<Option<Vec<_>>>()?;
        if let Some(filter) = join.filter() {
            columns.extend(
                filter
                    .column_indices()
                    .iter()
                    .filter(|column| column.side == side)
                    .map(|column| column.index),
            );
        }
        Some(Self {
            join,
            side,
            columns,
        })
    }

    /// The input whose rows the join returns.
    fn input(&self) -> &Arc<dyn ExecutionPlan> {
        match self.side {
            JoinSide::Left => self.join.left(),
            _ => self.join.right(),
        }
    }

    /// The input the join probes the rows of its input in.
    fn other(&self) -> &Arc<dyn ExecutionPlan> {
        match self.side {
            JoinSide::Left => self.join.right(),
            _ => self.join.left(),
        }
    }

    /// `plan` with the semi join applied where it returns the fewest rows, given that its
    /// `columns` are those of `plan`'s output, or `None` to leave it above `plan`. `below_join`
    /// tells whether `plan` is already an input of an inner join the semi join moved below.
    fn push(
        &self,
        plan: &Arc<dyn ExecutionPlan>,
        columns: &[usize],
        below_join: bool,
        statistics: &SessionStatistics,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        let here = |plan: &Arc<dyn ExecutionPlan>| -> Result<Option<Arc<dyn ExecutionPlan>>> {
            if below_join {
                Ok(Some(self.apply(plan, columns)?))
            } else {
                Ok(None)
            }
        };
        if let Some(projection) = plan.downcast_ref::<ProjectionExec>() {
            let Some(input_columns) = columns
                .iter()
                .map(|&index| {
                    projection
                        .expr()
                        .get(index)?
                        .expr
                        .downcast_ref::<Column>()
                        .map(Column::index)
                })
                .collect::<Option<Vec<_>>>()
            else {
                return here(plan);
            };
            return match self.push(projection.input(), &input_columns, below_join, statistics)? {
                Some(input) => Ok(Some(replace_children_if_necessary(
                    Arc::clone(plan),
                    vec![input],
                )?)),
                None => Ok(None),
            };
        }
        // Semi joins among themselves only: an anti join keeps its place, whose estimates
        // (`NOT EXISTS` with correlated conditions, `NOT IN`) are the least reliable.
        if let Some(lower) = plan
            .downcast_ref::<HashJoinExec>()
            .and_then(SemiJoin::try_new)
        {
            if is_semi(self.join.join_type()) && is_semi(lower.join.join_type()) {
                return self.push_below_semi_join(plan, &lower, columns, below_join, statistics);
            }
            return here(plan);
        }
        let Some(inner) = plan
            .downcast_ref::<HashJoinExec>()
            .filter(|join| *join.join_type() == JoinType::Inner)
        else {
            return here(plan);
        };
        let left_columns = inner.left().schema().fields().len();
        let Some(join_columns) = columns
            .iter()
            .map(|&index| match inner.projection.as_deref() {
                Some(projection) => projection.get(index).copied(),
                None => Some(index),
            })
            .collect::<Option<Vec<_>>>()
        else {
            return here(plan);
        };
        let (side, side_columns) = if join_columns.iter().all(|&index| index < left_columns) {
            (JoinSide::Left, join_columns)
        } else if join_columns.iter().all(|&index| index >= left_columns) {
            let right = join_columns
                .iter()
                .map(|&index| index - left_columns)
                .collect();
            (JoinSide::Right, right)
        } else {
            return here(plan);
        };
        let input = match side {
            JoinSide::Left => inner.left(),
            _ => inner.right(),
        };
        // Below the inner join only if the semi join then returns fewer rows than it does.
        let reduced = self.apply(input, &side_columns)?;
        let rows = |plan: &Arc<dyn ExecutionPlan>| -> Result<Option<usize>> {
            Ok(statistics
                .compute(plan.as_ref())?
                .num_rows
                .get_value()
                .copied())
        };
        match (rows(&reduced)?, rows(plan)?) {
            (Some(reduced_rows), Some(joined_rows)) if reduced_rows < joined_rows => {}
            _ => return here(plan),
        }
        let input = self
            .push(input, &side_columns, true, statistics)?
            .unwrap_or(reduced);
        let children = match side {
            JoinSide::Left => vec![input, Arc::clone(inner.right())],
            _ => vec![Arc::clone(inner.left()), input],
        };
        Ok(Some(replace_children_if_necessary(
            Arc::clone(plan),
            children,
        )?))
    }

    /// `plan`, the semi or anti join `lower` of the input whose rows both return, with this join
    /// applied below it if it then returns fewer rows than `lower` does: filters of one input in
    /// any order return the same rows, and the more selective first leaves the other fewer rows to
    /// probe, or to build on. A semi join of `k IN (SELECT ...)` above another that the planner
    /// put first, in the order of the query's conditions, moves below it if it keeps fewer rows.
    fn push_below_semi_join(
        &self,
        plan: &Arc<dyn ExecutionPlan>,
        lower: &SemiJoin<'_>,
        columns: &[usize],
        below_join: bool,
        statistics: &SessionStatistics,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        let here = |plan: &Arc<dyn ExecutionPlan>| -> Result<Option<Arc<dyn ExecutionPlan>>> {
            if below_join {
                Ok(Some(self.apply(plan, columns)?))
            } else {
                Ok(None)
            }
        };
        // A limit on the lower join's rows would apply after this join's filter.
        if lower.join.fetch().is_some() {
            return here(plan);
        }
        // The lower join returns its input's columns, or a projection of them.
        let Some(input_columns) = columns
            .iter()
            .map(|&index| match lower.join.projection.as_deref() {
                Some(projection) => projection.get(index).copied(),
                None => Some(index),
            })
            .collect::<Option<Vec<_>>>()
        else {
            return here(plan);
        };
        let input = lower.input();
        let reduced = self.apply(input, &input_columns)?;
        let rows = |plan: &Arc<dyn ExecutionPlan>| -> Result<Option<usize>> {
            Ok(statistics
                .compute(plan.as_ref())?
                .num_rows
                .get_value()
                .copied())
        };
        match (rows(&reduced)?, rows(plan)?) {
            (Some(reduced_rows), Some(lower_rows)) if reduced_rows < lower_rows => {}
            _ => return here(plan),
        }
        let input = self
            .push(input, &input_columns, true, statistics)?
            .unwrap_or(reduced);
        let children = match lower.side {
            JoinSide::Left => vec![input, Arc::clone(lower.other())],
            _ => vec![Arc::clone(lower.other()), input],
        };
        Ok(Some(replace_children_if_necessary(
            Arc::clone(plan),
            children,
        )?))
    }

    /// The semi join of `input`, whose output column `columns[i]` is the column of its input that
    /// the semi join's `i`-th key or filter column reads.
    fn apply(
        &self,
        input: &Arc<dyn ExecutionPlan>,
        columns: &[usize],
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let schema = input.schema();
        let keys = self.join.on().len();
        let on = self
            .join
            .on()
            .iter()
            .zip(columns)
            .map(|((left, right), &index)| {
                let key: PhysicalExprRef = Arc::new(Column::new(schema.field(index).name(), index));
                match self.side {
                    JoinSide::Left => (key, Arc::clone(right)),
                    _ => (Arc::clone(left), key),
                }
            })
            .collect();
        let filter = self.join.filter().map(|filter| {
            let mut input = columns[keys..].iter();
            let column_indices = filter
                .column_indices()
                .iter()
                .map(|column| {
                    if column.side == self.side {
                        ColumnIndex {
                            index: input.next().copied().unwrap_or(column.index),
                            side: self.side,
                        }
                    } else {
                        column.clone()
                    }
                })
                .collect();
            JoinFilter::new(
                Arc::clone(filter.expression()),
                column_indices,
                Arc::clone(filter.schema()),
            )
        });
        self.join
            .builder()
            .with_new_children(match self.side {
                JoinSide::Left => vec![Arc::clone(input), Arc::clone(self.other())],
                _ => vec![Arc::clone(self.other()), Arc::clone(input)],
            })?
            .with_on(on)
            .with_filter(filter)
            .with_projection(None)
            .build_exec()
    }
}

/// Whether a join of `join_type` returns the rows of one input with a match in the other.
fn is_semi(join_type: &JoinType) -> bool {
    matches!(join_type, JoinType::LeftSemi | JoinType::RightSemi)
}

/// `plan`'s output columns `projection`, in order.
fn project(plan: Arc<dyn ExecutionPlan>, projection: &[usize]) -> Result<Arc<dyn ExecutionPlan>> {
    let schema = plan.schema();
    let exprs = projection
        .iter()
        .map(|&index| {
            let name = schema.field(index).name();
            ProjectionExpr::new(Arc::new(Column::new(name, index)), name.clone())
        })
        .collect::<Vec<_>>();
    Ok(Arc::new(ProjectionExec::try_new(exprs, plan)?))
}

#[cfg(test)]
mod tests {
    use datafusion::common::NullEquality;
    use datafusion::physical_plan::joins::PartitionMode;

    use super::*;
    use crate::statistics::tests::table;

    fn join(
        left: Arc<dyn ExecutionPlan>,
        right: Arc<dyn ExecutionPlan>,
        keys: (usize, usize),
        join_type: JoinType,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let column = |plan: &Arc<dyn ExecutionPlan>, index: usize| -> PhysicalExprRef {
            Arc::new(Column::new(plan.schema().field(index).name(), index))
        };
        let on = vec![(column(&left, keys.0), column(&right, keys.1))];
        Ok(Arc::new(HashJoinExec::try_new(
            left,
            right,
            on,
            None,
            &join_type,
            None,
            PartitionMode::Auto,
            NullEquality::NullEqualsNothing,
            false,
        )?))
    }

    fn pushed(plan: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
        let mut config = ConfigOptions::default();
        config.optimizer.use_statistics_registry = true;
        PushDownSemiJoins.optimize(plan, &config)
    }

    fn join_type(plan: &Arc<dyn ExecutionPlan>) -> Option<JoinType> {
        plan.downcast_ref::<HashJoinExec>()
            .map(|join| *join.join_type())
    }

    #[test]
    fn selective_semi_joins_reduce_the_input_before_the_inner_join() -> Result<()> {
        // 100,000 orders of 1,000 customers; the semi join keeps 100 of them.
        let orders = table("o", 100_000, &[100_000, 1000]);
        let customers = table("c", 1000, &[1000]);
        let keys = table("k", 100, &[100]);
        let inner = join(orders, customers, (1, 0), JoinType::Inner)?;
        let plan = pushed(join(inner, keys, (0, 0), JoinType::LeftSemi)?)?;
        assert_eq!(join_type(&plan), Some(JoinType::Inner));
        assert_eq!(join_type(plan.children()[0]), Some(JoinType::LeftSemi));
        assert_eq!(plan.schema().fields().len(), 3);
        Ok(())
    }

    #[test]
    fn null_aware_anti_joins_of_their_right_input_move_below_inner_joins() -> Result<()> {
        // `NOT IN` of 100 keys, planned with the subquery's side built: the rows it filters are
        // its right input's.
        let orders = table("o", 100_000, &[100_000, 1000]);
        let customers = table("c", 1000, &[1000]);
        let keys = table("k", 100, &[100]);
        let inner = join(orders, customers, (1, 0), JoinType::Inner)?;
        let column = |plan: &Arc<dyn ExecutionPlan>, index: usize| -> PhysicalExprRef {
            Arc::new(Column::new(plan.schema().field(index).name(), index))
        };
        let on = vec![(column(&keys, 0), column(&inner, 0))];
        let anti: Arc<dyn ExecutionPlan> = Arc::new(HashJoinExec::try_new(
            keys,
            inner,
            on,
            None,
            &JoinType::RightAnti,
            None,
            PartitionMode::CollectLeft,
            NullEquality::NullEqualsNothing,
            true,
        )?);
        let plan = pushed(anti)?;
        assert_eq!(join_type(&plan), Some(JoinType::Inner));
        let pushed = plan.children()[0]
            .downcast_ref::<HashJoinExec>()
            .ok_or("no join")
            .map_err(|e| datafusion::common::DataFusionError::Internal(e.to_string()))?;
        assert_eq!(*pushed.join_type(), JoinType::RightAnti);
        assert!(pushed.null_aware);
        assert_eq!(plan.schema().fields().len(), 3);
        Ok(())
    }

    #[test]
    fn semi_joins_stay_above_inner_joins_that_return_fewer_rows() -> Result<()> {
        // The inner join keeps 1,000 orders; the semi join would keep 90,000 below it.
        let orders = table("o", 100_000, &[100_000, 1000]);
        let customers = table("c", 10, &[10]);
        let keys = table("k", 90_000, &[90_000]);
        let inner = join(orders, customers, (1, 0), JoinType::Inner)?;
        let plan = pushed(join(inner, keys, (0, 0), JoinType::LeftAnti)?)?;
        assert_eq!(join_type(&plan), Some(JoinType::LeftAnti));
        Ok(())
    }

    #[test]
    fn the_more_selective_of_two_semi_joins_filters_first() -> Result<()> {
        // 100,000 sales of 1,000 items and 10,000 customers; the item subquery keeps every item,
        // the customer subquery 100 customers. Planned in the order of the conditions, the item
        // join filters first.
        let sales = table("s", 100_000, &[1000, 10_000]);
        let items = table("i", 1000, &[1000]);
        let customers = table("c", 100, &[100]);
        let by_item = join(sales, items, (0, 0), JoinType::LeftSemi)?;
        let plan = pushed(join(by_item, customers, (1, 0), JoinType::LeftSemi)?)?;
        let lower = plan.children()[0];
        assert_eq!(join_type(&plan), Some(JoinType::LeftSemi));
        assert_eq!(join_type(lower), Some(JoinType::LeftSemi));
        // The customer join now filters the sales, and the item join filters what it kept.
        assert_eq!(plan.children()[1].schema().field(0).name(), "i0");
        assert_eq!(lower.children()[1].schema().field(0).name(), "c0");
        assert_eq!(plan.schema().fields().len(), 2);
        Ok(())
    }

    #[test]
    fn the_less_selective_of_two_semi_joins_stays_above() -> Result<()> {
        let sales = table("s", 100_000, &[1000, 10_000]);
        let items = table("i", 1000, &[1000]);
        let customers = table("c", 100, &[100]);
        let by_customer = join(sales, customers, (1, 0), JoinType::LeftSemi)?;
        let plan = pushed(join(by_customer, items, (0, 0), JoinType::LeftSemi)?)?;
        assert_eq!(plan.children()[1].schema().field(0).name(), "i0");
        assert_eq!(
            plan.children()[0].children()[1].schema().field(0).name(),
            "c0"
        );
        Ok(())
    }

    #[test]
    fn semi_and_anti_joins_keep_their_order() -> Result<()> {
        // Though the semi join keeps fewer rows than the anti join, and the anti join fewer than
        // the semi join below it, neither moves.
        let sales = table("s", 100_000, &[1000, 10_000]);
        let returned = table("r", 10, &[10]);
        let customers = table("c", 100, &[100]);
        let anti = join(
            Arc::clone(&sales),
            Arc::clone(&returned),
            (0, 0),
            JoinType::LeftAnti,
        )?;
        let plan = pushed(join(
            anti,
            Arc::clone(&customers),
            (1, 0),
            JoinType::LeftSemi,
        )?)?;
        assert_eq!(join_type(&plan), Some(JoinType::LeftSemi));
        assert_eq!(join_type(plan.children()[0]), Some(JoinType::LeftAnti));
        let items = table("i", 1000, &[1000]);
        let semi = join(sales, items, (0, 0), JoinType::LeftSemi)?;
        let plan = pushed(join(semi, customers, (1, 0), JoinType::LeftAnti)?)?;
        assert_eq!(join_type(&plan), Some(JoinType::LeftAnti));
        assert_eq!(join_type(plan.children()[0]), Some(JoinType::LeftSemi));
        Ok(())
    }
}
