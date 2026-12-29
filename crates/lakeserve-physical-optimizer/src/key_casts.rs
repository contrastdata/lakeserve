//! Join keys that are cast to a wider type, such as an `INT` key joined with a `BIGINT` one.
//!
//! The planner computes such a key in a projection under its join. Above other joins, that
//! projection hides them from the rules that move joins, which only see through projections of
//! plain columns: semi joins stay above the inner joins they could reduce, and the join reorder
//! leaves the joins below in the order they were written in, whatever they keep. [`LowerKeyCasts`]
//! computes the key at the relation its column comes from instead, so those rules see the joins as
//! if the column had the wider type.

use std::sync::Arc;

use datafusion::common::JoinType;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::config::ConfigOptions;
use datafusion::error::Result;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{CastExpr, Column};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::joins::{HashJoinExec, JoinOn};
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use lakeserve_common_datafusion::scan::{parquet_scan, scan_bucketings};

use crate::PhysicalOptimizerRule;

#[derive(Debug, Default)]
pub struct LowerKeyCasts;

impl PhysicalOptimizerRule for LowerKeyCasts {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        lower_key_casts(plan)
    }

    fn name(&self) -> &str {
        "LowerKeyCasts"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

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

/// The column of `input` that `expr` is, or is a [`KeyCast`] of: `expr` tells rows apart as it does.
pub(crate) fn key_column(
    expr: &Arc<dyn PhysicalExpr>,
    input: &Arc<dyn ExecutionPlan>,
) -> Option<usize> {
    match expr.downcast_ref::<Column>() {
        Some(column) => Some(column.index()),
        None => KeyCast::of(expr, input).map(|key| key.column),
    }
}

/// `plan` if it is a join that a cast of one of its columns can be computed below: an inner join,
/// or a semi or anti join, which returns rows of one input as they are.
fn passed_join(plan: &Arc<dyn ExecutionPlan>) -> Option<&HashJoinExec> {
    plan.downcast_ref::<HashJoinExec>().filter(|join| {
        matches!(
            join.join_type(),
            JoinType::Inner
                | JoinType::LeftSemi
                | JoinType::LeftAnti
                | JoinType::RightSemi
                | JoinType::RightAnti
        )
    })
}

/// The input of `join`, a [`passed_join`], and its column that is column `index` of the join's
/// rows before its projection.
fn source_of(join: &HashJoinExec, index: usize) -> (usize, usize) {
    let left = join.left().schema().fields().len();
    match join.join_type() {
        JoinType::LeftSemi | JoinType::LeftAnti => (0, index),
        JoinType::RightSemi | JoinType::RightAnti => (1, index),
        _ if index < left => (0, index),
        _ => (1, index - left),
    }
}

/// Whether `plan` is a [`passed_join`] below any projections.
fn over_join(plan: &Arc<dyn ExecutionPlan>) -> bool {
    match plan.downcast_ref::<ProjectionExec>() {
        Some(projection) => over_join(projection.input()),
        None => passed_join(plan).is_some(),
    }
}

/// `plan` with the casts that its joins compute for their keys above other joins computed below
/// those. The output of `plan` stays as it is.
fn lower_key_casts(plan: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
    plan.transform_down(|node| {
        let Some(join) = node.downcast_ref::<HashJoinExec>() else {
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

/// `plan`, with the same output, if its column `index` is a cast computed above a join and is now
/// computed below it.
fn lower_key(
    plan: &Arc<dyn ExecutionPlan>,
    index: usize,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    if let Some(join) = passed_join(plan) {
        let index = join.projection.as_ref().map_or(index, |out| out[index]);
        let mut children = [Arc::clone(join.left()), Arc::clone(join.right())];
        let (side, index) = source_of(join, index);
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

/// The keys of `join`, whose input on `side` now has `key`'s cast of its column `source` as column
/// `cast`. A join on that column itself takes the cast of both its keys, which `children` then
/// have: with the column for one join and its cast for another, no rule would know that the keys of
/// the two are equal, and filters of the one would not reach the inputs of the other. Only casts to
/// integers are taken: a join on integers is cheaper than one on the floats they would become.
fn join_on_cast(
    join: &HashJoinExec,
    key: &KeyCast<'_>,
    (side, source): (usize, usize),
    cast: usize,
    children: &mut [Arc<dyn ExecutionPlan>; 2],
) -> Result<JoinOn> {
    let mut on = join.on().to_vec();
    let index = |key: &Arc<dyn PhysicalExpr>| key.downcast_ref::<Column>().map(Column::index);
    let is_key = on.iter().any(|(left, right)| {
        let own = if side == 0 { left } else { right };
        index(own) == Some(source)
    });
    // The casts of two bucketed keys would be shuffled, where the keys themselves are not.
    if !is_key
        || !key.cast.cast_type().is_integer()
        || reads_buckets(join.left())? && reads_buckets(join.right())?
    {
        return Ok(on);
    }
    for (left, right) in &mut on {
        let (own, other) = if side == 0 {
            (left, right)
        } else {
            (right, left)
        };
        let (Some(own_index), Some(other_index)) = (index(own), index(other)) else {
            continue;
        };
        if own_index != source {
            continue;
        }
        let schema = children[1 - side].schema();
        let name = format!(
            "CAST({} AS {})",
            schema.field(other_index).name(),
            key.cast.cast_type()
        );
        let (child, other_cast) = with_cast(&children[1 - side], key, other_index, &name)?;
        children[1 - side] = child;
        let column = |side: usize, index: usize| {
            let schema = children[side].schema();
            Arc::new(Column::new(schema.field(index).name(), index)) as Arc<dyn PhysicalExpr>
        };
        *own = column(side, cast);
        *other = column(1 - side, other_cast);
    }
    Ok(on)
}

/// Whether a scan below `plan` reads files that are bucketed by one of its columns.
fn reads_buckets(plan: &Arc<dyn ExecutionPlan>) -> Result<bool> {
    plan.exists(|node| {
        Ok(parquet_scan(node).is_some_and(|(scan, _)| !scan_bucketings(scan).is_empty()))
    })
}

/// `plan` with `key`'s cast of its column `column` among its columns, after those it has, and the
/// cast's index: computed below the joins of `plan`, and once if it already is.
fn with_cast(
    plan: &Arc<dyn ExecutionPlan>,
    key: &KeyCast<'_>,
    column: usize,
    name: &str,
) -> Result<(Arc<dyn ExecutionPlan>, usize)> {
    if let Some(join) = passed_join(plan) {
        let inner = *join.join_type() == JoinType::Inner;
        let mut children = [Arc::clone(join.left()), Arc::clone(join.right())];
        let widths = children
            .each_ref()
            .map(|child| child.schema().fields().len());
        let (side, source) = match &join.projection {
            Some(output) => source_of(join, output[column]),
            None => source_of(join, column),
        };
        let mut output = match &join.projection {
            Some(output) => output.to_vec(),
            None if inner => (0..widths[0] + widths[1]).collect(),
            None => (0..widths[side]).collect(),
        };
        let mut cast;
        (children[side], cast) = with_cast(&children[side], key, source, name)?;
        let on = join_on_cast(join, key, (side, source), cast, &mut children)?;
        let left = children[0].schema().fields().len();
        if inner {
            // The right input's columns come after the left's, which may now be more.
            for index in output.iter_mut().filter(|index| **index >= widths[0]) {
                *index = *index - widths[0] + left;
            }
            cast += side * left;
        }
        let index = output.iter().position(|&index| index == cast);
        let index = index.unwrap_or_else(|| {
            output.push(cast);
            output.len() - 1
        });
        let join = join
            .builder()
            .with_new_children(children.to_vec())?
            .with_on(on)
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
    use datafusion::arrow::array::{ArrayRef, Float64Array, Int32Array, Int64Array, RecordBatch};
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
        join_of(JoinType::Inner, left, right, on, projection)
    }

    fn join_of(
        join_type: JoinType,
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
            &join_type,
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
    async fn keys_of_semi_joins_are_cast_below_the_joins() {
        let semi = |join_type, plan, key: &str, projection| {
            let plan = cast(plan, key, DataType::Int64);
            let key = format!("cast_{key}");
            match join_type {
                JoinType::LeftSemi | JoinType::LeftAnti => {
                    join_of(join_type, plan, dimension("y", 2), (&key, "y"), projection)
                }
                _ => join_of(join_type, dimension("y", 2), plan, ("y", &key), projection),
            }
        };
        for join_type in [
            JoinType::LeftSemi,
            JoinType::LeftAnti,
            JoinType::RightSemi,
            JoinType::RightAnti,
        ] {
            for projection in [None, Some(vec![2, 4, 1])] {
                // Below an inner join, and below another semi join above it.
                let plan = cast(fact(), "a", DataType::Int64);
                let plan = join(plan, dimension("x", 3), ("cast_a", "x"), None);
                let plan = semi(join_type, plan, "b", projection.clone());
                assert_eq!(casts(&plan), (1, 2));
                check(Arc::clone(&plan), (0, 2)).await;
                let plan = semi(join_type, plan, "c", None);
                assert_eq!(casts(&plan), (2, 3));
                check(Arc::clone(&plan), (0, 3)).await;
                let plan = join(dimension("z", 4), plan, ("z", "cast_c"), None);
                check(plan, (0, 3)).await;
            }
        }
    }

    /// A join on the column itself takes its cast too, so that all its keys are known to be equal.
    #[tokio::test]
    async fn joins_on_the_column_itself_take_the_cast() {
        let returns = || {
            let keys = int((0..9).map(|row| (row != 4).then_some(row % 2)));
            table(vec![("r", keys), ("amount", bigint(0..9))])
        };
        for join_type in [JoinType::Inner, JoinType::LeftSemi, JoinType::LeftAnti] {
            for swap in [false, true] {
                let plan = if swap {
                    join_of(join_type.swap(), returns(), fact(), ("r", "a"), None)
                } else {
                    join_of(join_type, fact(), returns(), ("a", "r"), None)
                };
                let plan = cast(plan, "a", DataType::Int64);
                let plan = join(dimension("x", 3), plan, ("x", "cast_a"), None);
                assert_eq!(casts(&plan), (1, 1));
                check(Arc::clone(&plan), (0, 2)).await;
                lower_key_casts(plan)
                    .unwrap()
                    .apply(|node| {
                        if let Some(join) = node.downcast_ref::<HashJoinExec>() {
                            for (left, right) in join.on() {
                                for (key, input) in [(left, join.left()), (right, join.right())] {
                                    let key = key.data_type(&input.schema())?;
                                    assert_eq!(key, DataType::Int64);
                                }
                            }
                        }
                        Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
                    })
                    .unwrap();
            }
        }
    }

    #[tokio::test]
    async fn joins_on_integers_do_not_take_casts_to_floats() {
        let returns = table(vec![("r", int((0..9).map(|row| Some(row % 2))))]);
        let plan = join(fact(), returns, ("a", "r"), None);
        let plan = cast(plan, "a", DataType::Float64);
        let floats: ArrayRef = Arc::new(Float64Array::from_iter_values([0.0, 1.0]));
        let plan = join(table(vec![("x", floats)]), plan, ("x", "cast_a"), None);
        check(plan, (0, 1)).await;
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
