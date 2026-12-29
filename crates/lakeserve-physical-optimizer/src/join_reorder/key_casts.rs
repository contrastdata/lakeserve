//! Join keys that are cast to a wider type, such as an `INT` key joined with a `BIGINT` one.
//!
//! The planner computes such a key in a projection under its join. Above other joins, that
//! projection hides them from the reorder, which only sees through projections of plain columns: the
//! joins below it stay in the order they were written in, whatever they keep. [`lower_key_casts`]
//! computes the key at the relation its column comes from instead, so the reorder sees the joins as
//! if the column had the wider type.

use std::sync::Arc;

use datafusion::common::JoinType;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::error::Result;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{CastExpr, Column};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::joins::HashJoinExec;
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};

/// A cast of a column that keeps every value apart and in order, and cannot fail: it may run on
/// rows that a join would have dropped.
struct KeyCast<'a> {
    cast: &'a CastExpr,
    column: usize,
}

impl<'a> KeyCast<'a> {
    /// `expr` of `input`'s columns, if it is one between types of fixed width: casts of strings
    /// copy them, which is worth doing for no more rows than needed.
    fn of(expr: &'a Arc<dyn PhysicalExpr>, input: &Arc<dyn ExecutionPlan>) -> Option<Self> {
        let cast = expr.downcast_ref::<CastExpr>()?;
        let column = cast.expr().downcast_ref::<Column>()?.index();
        let schema = input.schema();
        let source = schema.fields().get(column)?.data_type();
        (source.is_primitive() && cast.is_bigger_cast(source)).then_some(Self { cast, column })
    }

    /// The same cast of column `column` of `input`.
    fn on(&self, input: &Arc<dyn ExecutionPlan>, column: usize) -> Result<Arc<dyn PhysicalExpr>> {
        let name = input.schema().field(column).name().clone();
        let source: Arc<dyn PhysicalExpr> = Arc::new(Column::new(&name, column));
        Arc::new(self.cast.clone()).with_new_children(vec![source])
    }
}

fn inner_join(plan: &Arc<dyn ExecutionPlan>) -> Option<&HashJoinExec> {
    plan.downcast_ref::<HashJoinExec>()
        .filter(|join| *join.join_type() == JoinType::Inner)
}

/// Whether `plan` is an inner join below any projections.
fn over_join(plan: &Arc<dyn ExecutionPlan>) -> bool {
    match plan.downcast_ref::<ProjectionExec>() {
        Some(projection) => over_join(projection.input()),
        None => inner_join(plan).is_some(),
    }
}

/// `plan` with the casts that its inner joins compute for their keys above other inner joins
/// computed below those. The output of `plan` stays as it is.
pub(super) fn lower_key_casts(plan: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
    plan.transform_down(|node| {
        let Some(join) = inner_join(&node) else {
            return Ok(Transformed::no(node));
        };
        let mut left = Arc::clone(join.left());
        let mut right = Arc::clone(join.right());
        let mut lowered = false;
        for (left_key, right_key) in join.on() {
            for (side, key) in [(&mut left, left_key), (&mut right, right_key)] {
                if let Some(key) = key.downcast_ref::<Column>()
                    && let Some(plan) = lower_key(side, key.index())?
                {
                    *side = plan;
                    lowered = true;
                }
            }
        }
        if !lowered {
            return Ok(Transformed::no(node));
        }
        let join = join.builder().with_new_children(vec![left, right])?;
        Ok(Transformed::yes(join.reset_state().build_exec()?))
    })
    .map(|transformed| transformed.data)
}

/// `plan`, with the same output, if its column `index` is a cast computed above an inner join and
/// is now computed below it.
fn lower_key(
    plan: &Arc<dyn ExecutionPlan>,
    index: usize,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    if let Some(join) = inner_join(plan) {
        let index = join.projection.as_ref().map_or(index, |out| out[index]);
        let width = join.left().schema().fields().len();
        let mut children = [Arc::clone(join.left()), Arc::clone(join.right())];
        let (side, index) = if index < width {
            (0, index)
        } else {
            (1, index - width)
        };
        let Some(child) = lower_key(&children[side], index)? else {
            return Ok(None);
        };
        children[side] = child;
        let join = join.builder().with_new_children(children.to_vec())?;
        return join.reset_state().build_exec().map(Some);
    }
    let Some(projection) = plan.downcast_ref::<ProjectionExec>() else {
        return Ok(None);
    };
    let input = projection.input();
    if !over_join(input) {
        return Ok(None);
    }
    let mut exprs = projection.expr().to_vec();
    let expr = &exprs[index].expr;
    let input = if let Some(column) = expr.downcast_ref::<Column>() {
        let Some(input) = lower_key(input, column.index())? else {
            return Ok(None);
        };
        input
    } else if let Some(key) = KeyCast::of(expr, input) {
        let (input, column) = with_cast(input, &key, key.column, &exprs[index].alias)?;
        let name = input.schema().field(column).name().clone();
        exprs[index].expr = Arc::new(Column::new(&name, column));
        input
    } else {
        return Ok(None);
    };
    let lowered = ProjectionExec::try_new(exprs, input)?;
    Ok((lowered.schema() == plan.schema()).then(|| Arc::new(lowered) as _))
}

/// `plan` with `key`'s cast of its column `column` among its columns, after those it has, and the
/// cast's index: computed below the inner joins of `plan`, and once if it already is.
fn with_cast(
    plan: &Arc<dyn ExecutionPlan>,
    key: &KeyCast<'_>,
    column: usize,
    name: &str,
) -> Result<(Arc<dyn ExecutionPlan>, usize)> {
    if let Some(join) = inner_join(plan) {
        let width = join.left().schema().fields().len();
        let all = width + join.right().schema().fields().len();
        let mut output = match &join.projection {
            Some(output) => output.to_vec(),
            None => (0..all).collect(),
        };
        let source = output[column];
        let mut children = [Arc::clone(join.left()), Arc::clone(join.right())];
        let cast = if source < width {
            let (left, cast) = with_cast(&children[0], key, source, name)?;
            let added = left.schema().fields().len() - width;
            for index in &mut output {
                if *index >= width {
                    *index += added;
                }
            }
            children[0] = left;
            cast
        } else {
            let (right, cast) = with_cast(&children[1], key, source - width, name)?;
            children[1] = right;
            width + cast
        };
        let index = output.iter().position(|&index| index == cast);
        let index = index.unwrap_or_else(|| {
            output.push(cast);
            output.len() - 1
        });
        let join = join
            .builder()
            .with_new_children(children.to_vec())?
            .with_projection(Some(output))
            .reset_state()
            .build_exec()?;
        return Ok((join, index));
    }
    if let Some(projection) = plan.downcast_ref::<ProjectionExec>()
        && let Some(source) = projection.expr()[column].expr.downcast_ref::<Column>()
    {
        let input = projection.input();
        let mut exprs = projection.expr().to_vec();
        let expr = key.on(input, source.index())?;
        if let Some(index) = exprs.iter().position(|known| known.expr.eq(&expr)) {
            return Ok((Arc::clone(plan), index));
        }
        if over_join(input) {
            let (input, cast) = with_cast(input, key, source.index(), name)?;
            let known = exprs.iter().position(|known| {
                let known = known.expr.downcast_ref::<Column>();
                known.is_some_and(|known| known.index() == cast)
            });
            let index = known.unwrap_or_else(|| {
                let column = Column::new(input.schema().field(cast).name(), cast);
                exprs.push(ProjectionExpr::new(Arc::new(column), name));
                exprs.len() - 1
            });
            return Ok((Arc::new(ProjectionExec::try_new(exprs, input)?), index));
        }
        exprs.push(ProjectionExpr::new(expr, name));
        let index = exprs.len() - 1;
        let projection = ProjectionExec::try_new(exprs, Arc::clone(input))?;
        return Ok((Arc::new(projection), index));
    }
    let schema = plan.schema();
    let mut exprs = schema
        .fields()
        .iter()
        .enumerate()
        .map(|(index, field)| {
            ProjectionExpr::new(Arc::new(Column::new(field.name(), index)), field.name())
        })
        .collect::<Vec<_>>();
    exprs.push(ProjectionExpr::new(key.on(plan, column)?, name));
    let projection = ProjectionExec::try_new(exprs, Arc::clone(plan))?;
    Ok((Arc::new(projection), schema.fields().len()))
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::arrow::array::{ArrayRef, Int32Array, Int64Array, RecordBatch};
    use datafusion::arrow::datatypes::DataType;
    use datafusion::arrow::util::pretty::pretty_format_batches;
    use datafusion::common::NullEquality;
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::physical_plan::joins::PartitionMode;
    use datafusion::physical_plan::{collect, displayable};
    use datafusion::prelude::SessionContext;

    use super::*;

    fn table(columns: Vec<(&str, ArrayRef)>) -> Arc<dyn ExecutionPlan> {
        let batch = RecordBatch::try_from_iter(columns).unwrap();
        MemorySourceConfig::try_new_exec(&[vec![batch.clone()]], batch.schema(), None).unwrap()
    }

    fn column(plan: &Arc<dyn ExecutionPlan>, name: &str) -> Arc<dyn PhysicalExpr> {
        let index = plan.schema().index_of(name).unwrap();
        Arc::new(Column::new(name, index))
    }

    fn join(
        left: Arc<dyn ExecutionPlan>,
        right: Arc<dyn ExecutionPlan>,
        on: (&str, &str),
        projection: Option<Vec<usize>>,
    ) -> Arc<dyn ExecutionPlan> {
        let on = vec![(column(&left, on.0), column(&right, on.1))];
        let join = HashJoinExec::try_new(
            left,
            right,
            on,
            None,
            &JoinType::Inner,
            projection,
            PartitionMode::CollectLeft,
            NullEquality::NullEqualsNothing,
            false,
        );
        Arc::new(join.unwrap())
    }

    /// `plan` and `name` cast to `data_type`, as the planner computes a key.
    fn cast(
        plan: Arc<dyn ExecutionPlan>,
        name: &str,
        data_type: DataType,
    ) -> Arc<dyn ExecutionPlan> {
        let mut exprs = plan
            .schema()
            .fields()
            .iter()
            .map(|field| ProjectionExpr::new(column(&plan, field.name()), field.name()))
            .collect::<Vec<_>>();
        let cast = CastExpr::new(column(&plan, name), data_type, None);
        exprs.push(ProjectionExpr::new(Arc::new(cast), format!("cast_{name}")));
        Arc::new(ProjectionExec::try_new(exprs, plan).unwrap())
    }

    fn int(values: impl IntoIterator<Item = Option<i32>>) -> ArrayRef {
        Arc::new(Int32Array::from_iter(values))
    }

    fn bigint(values: impl IntoIterator<Item = i64>) -> ArrayRef {
        Arc::new(Int64Array::from_iter_values(values))
    }

    fn fact() -> Arc<dyn ExecutionPlan> {
        let keys = |count: i32| int((0..40).map(move |row| (row % 7 != 0).then_some(row % count)));
        table(vec![("a", keys(3)), ("b", keys(5)), ("c", keys(4))])
    }

    fn dimension(name: &str, keys: i64) -> Arc<dyn ExecutionPlan> {
        let value = format!("{name}_value");
        table(vec![
            (name, bigint(0..keys)),
            (&value, bigint((0..keys).map(|key| key * 10))),
        ])
    }

    async fn rows(plan: Arc<dyn ExecutionPlan>) -> String {
        let batches = collect(plan, SessionContext::new().task_ctx());
        let rows = pretty_format_batches(&batches.await.unwrap()).unwrap();
        let rows = rows.to_string();
        let mut rows = rows.lines().collect::<Vec<_>>();
        rows.sort_unstable();
        rows.join("\n")
    }

    /// The casts of `plan` computed above a join, and all of them.
    fn casts(plan: &Arc<dyn ExecutionPlan>) -> (usize, usize) {
        let (mut above, mut all) = (0, 0);
        plan.apply(|node| {
            if let Some(projection) = node.downcast_ref::<ProjectionExec>() {
                let exprs = projection.expr().iter();
                let casts = exprs.filter(|expr| expr.expr.is::<CastExpr>()).count();
                all += casts;
                if over_join(projection.input()) {
                    above += casts;
                }
            }
            Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
        })
        .unwrap();
        (above, all)
    }

    async fn check(plan: Arc<dyn ExecutionPlan>, casts_after: (usize, usize)) {
        let lowered = lower_key_casts(Arc::clone(&plan)).unwrap();
        let text = displayable(lowered.as_ref()).indent(false).to_string();
        assert_eq!(casts(&lowered), casts_after, "{text}");
        assert_eq!(lowered.schema(), plan.schema(), "{text}");
        assert_eq!(rows(lowered).await, rows(plan).await, "{text}");
    }

    #[tokio::test]
    async fn keys_are_cast_below_the_joins() {
        let first = cast(fact(), "a", DataType::Int64);
        for (left, projection) in [(true, None), (true, Some(vec![6, 2, 1])), (false, None)] {
            let dimension_a = dimension("x", 3);
            // The fact table's columns move with the side it is on and the join's projection.
            let one = if left {
                join(Arc::clone(&first), dimension_a, ("cast_a", "x"), None)
            } else {
                join(dimension_a, Arc::clone(&first), ("x", "cast_a"), None)
            };
            let one = cast(one, "b", DataType::Int64);
            let two = join(dimension("y", 4), one, ("y", "cast_b"), projection.clone());
            assert_eq!(casts(&two), (1, 2));
            check(Arc::clone(&two), (0, 2)).await;
            if projection.is_none() {
                let three = cast(two, "c", DataType::Int64);
                let three = join(three, dimension("z", 3), ("cast_c", "z"), None);
                assert_eq!(casts(&three), (2, 3));
                check(three, (0, 3)).await;
            }
        }
    }

    #[tokio::test]
    async fn a_column_is_cast_once_for_all_its_joins() {
        let plan = cast(fact(), "a", DataType::Int64);
        let plan = join(
            plan,
            dimension("x", 3),
            ("cast_a", "x"),
            Some(vec![0, 1, 5]),
        );
        let plan = cast(plan, "a", DataType::Int64);
        let plan = join(plan, dimension("y", 2), ("cast_a", "y"), None);
        assert_eq!(casts(&plan), (1, 2));
        check(plan, (0, 1)).await;
    }

    #[tokio::test]
    async fn casts_that_can_fail_or_merge_values_stay() {
        let ints = table(vec![
            ("a", bigint([1, 2, 3])),
            ("b", int([Some(1), Some(2), None])),
        ]);
        let plan = join(ints, dimension("x", 4), ("a", "x"), None);
        let narrowed = cast(Arc::clone(&plan), "x_value", DataType::Int32);
        let keys = table(vec![("k", int([Some(10), Some(20)]))]);
        let narrowed = join(narrowed, keys, ("cast_x_value", "k"), None);
        check(narrowed, (1, 1)).await;
        // Nor does a cast move that no join has for a key.
        let shown = cast(plan, "b", DataType::Int64);
        check(join(shown, dimension("y", 4), ("a", "y"), None), (1, 1)).await;
    }
}
