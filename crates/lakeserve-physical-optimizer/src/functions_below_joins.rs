//! String functions computed above joins that return more rows than the inputs the strings come
//! from, such as the first word of an item's description for each of its sales.
//!
//! The planner computes such a function in a projection or as a key of an aggregation above the
//! joins, once for each row they return, though it has no more results than the input has rows.
//! [`FunctionsBelowJoins`] computes it at the input instead, in the manner of Trino's
//! `PushProjectionThroughJoin` and of the placement of expensive predicates by their rank
//! (Hellerstein and Stonebraker, "Predicate Migration", SIGMOD 1993): where the plan is estimated
//! to have the fewest rows, and only if they are far fewer than those the function is computed for
//! now. The joins then carry the result in place of the string, unless something else needs that
//! too, and rules after this one see a plain column.
//!
//! Below a join the function sees rows that the join drops, so it must not fail on any (see
//! [`is_infallible_string_function`]).

use std::collections::BTreeSet;
use std::sync::Arc;

use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{JoinSide, JoinType, internal_err};
use datafusion::config::ConfigOptions;
use datafusion::error::Result;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_optimizer::{ConfigOnlyContext, PhysicalOptimizerContext};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateInputMode, PhysicalGroupBy};
use datafusion::physical_plan::joins::HashJoinExec;
use datafusion::physical_plan::joins::utils::{ColumnIndex, JoinFilter};
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use lakeserve_function::infallible::is_infallible_string_function;

use crate::PhysicalOptimizerRule;
use crate::statistics::session_statistics;

/// How many times the rows of the input the function is computed for above the joins, at least:
/// estimates may be off, and the input's rows are read whatever the joins keep of them.
const MIN_REPEATS: usize = 2;

#[derive(Debug, Default)]
pub struct FunctionsBelowJoins;

impl PhysicalOptimizerRule for FunctionsBelowJoins {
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
        functions_below_joins(plan, &|plan| {
            let statistics = statistics.compute(plan.as_ref())?;
            Ok(statistics.num_rows.get_value().copied())
        })
    }

    fn name(&self) -> &str {
        "FunctionsBelowJoins"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// The estimated rows of a plan.
type Rows<'a> = dyn Fn(&Arc<dyn ExecutionPlan>) -> Result<Option<usize>> + 'a;

/// `plan` with the functions of all its projections computed below joins where that is worth it.
fn functions_below_joins(
    plan: Arc<dyn ExecutionPlan>,
    rows: &Rows<'_>,
) -> Result<Arc<dyn ExecutionPlan>> {
    plan.transform_up(|node| {
        Ok(match lower_functions(&node, rows)? {
            Some(lowered) => Transformed::yes(lowered),
            None => Transformed::no(node),
        })
    })
    .map(|transformed| transformed.data)
}

/// A function of `plan`'s columns to compute `depth` operators below it: at `plan` itself if 0.
#[derive(Debug, Clone)]
struct Lowered {
    expr: Arc<dyn PhysicalExpr>,
    /// The name of its column.
    name: String,
    depth: usize,
}

/// `plan` with the functions that it computes over joins computed below them, if it is a
/// projection or groups rows by such functions, and some are worth it.
fn lower_functions(
    plan: &Arc<dyn ExecutionPlan>,
    rows: &Rows<'_>,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    let lowered = if let Some(projection) = plan.downcast_ref::<ProjectionExec>() {
        let input = projection.input();
        let exprs = projection.expr().iter();
        let functions = find_functions(input, exprs.map(|e| (&e.expr, &e.alias)), rows)?;
        if functions.is_empty() {
            return Ok(None);
        }
        project(input, projection.expr().to_vec(), &functions)?
    } else if let Some(aggregate) = plan.downcast_ref::<AggregateExec>()
        && aggregate.mode().input_mode() == AggregateInputMode::Raw
        // The rules that let an aggregation stop early run after this one.
        && aggregate.limit_options().is_none()
    {
        let groups = aggregate.group_expr().expr().iter();
        let groups = groups.map(|(expr, name)| (expr, name));
        let functions = find_functions(aggregate.input(), groups, rows)?;
        if functions.is_empty() {
            return Ok(None);
        }
        group_by_columns(aggregate, &functions)?
    } else {
        return Ok(None);
    };
    Ok((lowered.schema() == plan.schema()).then_some(lowered))
}

/// The functions among `exprs` of the columns of `input`, which have names, that are worth
/// computing below it.
fn find_functions<'a>(
    input: &Arc<dyn ExecutionPlan>,
    exprs: impl Iterator<Item = (&'a Arc<dyn PhysicalExpr>, &'a String)>,
    rows: &Rows<'_>,
) -> Result<Vec<Lowered>> {
    let schema = input.schema();
    let mut functions: Vec<Lowered> = vec![];
    for (expr, name) in exprs {
        expr.apply(|node| {
            if !is_infallible_string_function(node, &schema) {
                return Ok(TreeNodeRecursion::Continue);
            }
            if functions.iter().all(|known| !known.expr.eq(node))
                && let Some(depth) = best_depth(input, node, rows)?
            {
                // The name of the output that it is, or one for a part of an output.
                let name = if Arc::ptr_eq(node, expr) {
                    name.clone()
                } else {
                    format!("__function_{}", functions.len() + 1)
                };
                functions.push(Lowered {
                    expr: Arc::clone(node),
                    name,
                    depth,
                });
            }
            Ok(TreeNodeRecursion::Jump)
        })?;
    }
    Ok(functions)
}

/// `aggregate` with `functions` of its input's columns that it groups by computed where they say.
///
/// Its other columns stay where they are in its input, so that its aggregates stay as those of the
/// aggregation that completes it, which a later rule compares before it combines the two. A
/// function takes the place of a column that nothing but functions reads.
fn group_by_columns(
    aggregate: &AggregateExec,
    functions: &[Lowered],
) -> Result<Arc<dyn ExecutionPlan>> {
    let input = aggregate.input();
    let schema = input.schema();
    let groups = aggregate.group_expr();
    let mut read = BTreeSet::new();
    for (expr, _) in groups.expr() {
        read.extend(columns_beside(expr, functions)?);
    }
    for aggregate in aggregate.aggr_expr() {
        let exprs = aggregate.all_expressions();
        for expr in exprs.args.iter().chain(&exprs.order_by_exprs) {
            read.extend(collect_columns(expr).iter().map(Column::index));
        }
    }
    for filter in aggregate.filter_expr().iter().flatten() {
        read.extend(collect_columns(filter).iter().map(Column::index));
    }
    let mut exprs = schema
        .fields()
        .iter()
        .enumerate()
        .map(|(index, field)| {
            ProjectionExpr::new(Arc::new(Column::new(field.name(), index)), field.name())
        })
        .collect::<Vec<_>>();
    // The column of its new input that each function is.
    let mut places = Vec::with_capacity(functions.len());
    for function in functions {
        let expr = ProjectionExpr::new(Arc::clone(&function.expr), function.name.clone());
        let free = collect_columns(&function.expr)
            .iter()
            .map(Column::index)
            .find(|index| !read.contains(index) && !places.contains(index));
        places.push(free.unwrap_or(exprs.len()));
        match free {
            Some(index) => exprs[index] = expr,
            None => exprs.push(expr),
        }
    }
    let input = project(input, exprs, functions)?;
    let grouped = groups
        .expr()
        .iter()
        .map(|(expr, name)| {
            let expr = Arc::clone(expr).transform_down(|node| {
                let Some(known) = functions.iter().position(|known| known.expr.eq(&node)) else {
                    return Ok(Transformed::no(node));
                };
                let column = Column::new(&functions[known].name, places[known]);
                Ok(Transformed::new(
                    Arc::new(column) as Arc<dyn PhysicalExpr>,
                    true,
                    TreeNodeRecursion::Jump,
                ))
            })?;
            Ok((expr.data, name.clone()))
        })
        .collect::<Result<Vec<_>>>()?;
    let groups = PhysicalGroupBy::new(
        grouped,
        groups.null_expr().to_vec(),
        groups.groups().to_vec(),
        groups.has_grouping_set(),
    );
    let input_schema = input.schema();
    let lowered = AggregateExec::try_new(
        *aggregate.mode(),
        groups,
        aggregate.aggr_expr().to_vec(),
        aggregate.filter_expr().to_vec(),
        input,
        input_schema,
    )?;
    Ok(Arc::new(
        lowered.with_keeps_aggregating(aggregate.keeps_aggregating()),
    ))
}

/// The columns that `expr` reads outside `functions`.
fn columns_beside(expr: &Arc<dyn PhysicalExpr>, functions: &[Lowered]) -> Result<BTreeSet<usize>> {
    let mut columns = BTreeSet::new();
    expr.apply(|node| {
        if functions.iter().any(|function| function.expr.eq(node)) {
            return Ok(TreeNodeRecursion::Jump);
        }
        columns.extend(node.downcast_ref::<Column>().map(Column::index));
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(columns)
}

/// How many operators below `plan` the function `expr` of its columns is computed for the fewest
/// rows, if those are at most a [`MIN_REPEATS`]th of the rows of `plan`.
fn best_depth(
    plan: &Arc<dyn ExecutionPlan>,
    expr: &Arc<dyn PhysicalExpr>,
    rows: &Rows<'_>,
) -> Result<Option<usize>> {
    let Some((side, mut expr)) = step(plan, expr)? else {
        return Ok(None);
    };
    let Some(above) = rows(plan)? else {
        return Ok(None);
    };
    let mut plan = child(plan, side);
    let mut depth = 1;
    let mut best: Option<(usize, usize)> = None;
    loop {
        if let Some(count) = rows(&plan)?
            && best.is_none_or(|(fewest, _)| count < fewest)
        {
            best = Some((count, depth));
        }
        let Some((side, below)) = step(&plan, &expr)? else {
            break;
        };
        plan = child(&plan, side);
        expr = below;
        depth += 1;
    }
    Ok(best
        .filter(|(fewest, _)| fewest.saturating_mul(MIN_REPEATS) <= above)
        .map(|(_, depth)| depth))
}

fn child(plan: &Arc<dyn ExecutionPlan>, side: usize) -> Arc<dyn ExecutionPlan> {
    Arc::clone(plan.children()[side])
}

/// The child of `plan` that has all the columns of `expr`, a function of the columns of `plan`,
/// and the function of the child's columns: `plan` is a join that returns rows of that child as
/// they are, or a projection of its columns.
fn step(
    plan: &Arc<dyn ExecutionPlan>,
    expr: &Arc<dyn PhysicalExpr>,
) -> Result<Option<(usize, Arc<dyn PhysicalExpr>)>> {
    let source = |column: usize| -> Option<(usize, usize)> {
        if let Some(join) = plan.downcast_ref::<HashJoinExec>() {
            let column = match &join.projection {
                Some(output) => *output.get(column)?,
                None => column,
            };
            return source_of(join, column).filter(|(side, _)| preserves(join, *side));
        }
        let projection = plan.downcast_ref::<ProjectionExec>()?;
        let column = projection.expr().get(column)?.expr.downcast_ref::<Column>();
        column.map(|column| (0, column.index()))
    };
    let mut common = None;
    for column in collect_columns(expr) {
        let Some((side, _)) = source(column.index()) else {
            return Ok(None);
        };
        if *common.get_or_insert(side) != side {
            return Ok(None);
        }
    }
    let Some(side) = common else {
        return Ok(None);
    };
    let input = child(plan, side);
    let expr = with_columns(expr, &input, |column| Some(source(column)?.1))?;
    Ok(expr.map(|expr| (side, expr)))
}

/// The input of `join` and its column that is column `index` of the join's rows before its
/// projection, unless it is one the join computes.
fn source_of(join: &HashJoinExec, index: usize) -> Option<(usize, usize)> {
    let left = join.left().schema().fields().len();
    match join.join_type() {
        JoinType::LeftSemi | JoinType::LeftAnti => Some((0, index)),
        JoinType::RightSemi | JoinType::RightAnti => Some((1, index)),
        JoinType::LeftMark | JoinType::RightMark => None,
        _ if index < left => Some((0, index)),
        _ => Some((1, index - left)),
    }
}

/// Whether `join` returns rows of its input on `side` as they are, and never NULLs for them.
fn preserves(join: &HashJoinExec, side: usize) -> bool {
    match join.join_type() {
        JoinType::Inner => true,
        JoinType::Left | JoinType::LeftSemi | JoinType::LeftAnti => side == 0,
        JoinType::Right | JoinType::RightSemi | JoinType::RightAnti => side == 1,
        JoinType::Full | JoinType::LeftMark | JoinType::RightMark => false,
    }
}

/// `expr` with column `new(index)` of `input` for each of its columns, if all have one.
fn with_columns(
    expr: &Arc<dyn PhysicalExpr>,
    input: &Arc<dyn ExecutionPlan>,
    new: impl Fn(usize) -> Option<usize>,
) -> Result<Option<Arc<dyn PhysicalExpr>>> {
    let schema = input.schema();
    let mut known = true;
    let expr = Arc::clone(expr).transform_up(|node| {
        let Some(column) = node.downcast_ref::<Column>() else {
            return Ok(Transformed::no(node));
        };
        let field =
            new(column.index()).and_then(|index| Some((index, schema.fields().get(index)?)));
        let Some((index, field)) = field else {
            known = false;
            return Ok(Transformed::no(node));
        };
        Ok(Transformed::yes(Arc::new(Column::new(field.name(), index))))
    })?;
    Ok(known.then_some(expr.data))
}

/// `exprs` of the columns of `input`, with `functions` among them computed where they say.
fn project(
    input: &Arc<dyn ExecutionPlan>,
    exprs: Vec<ProjectionExpr>,
    functions: &[Lowered],
) -> Result<Arc<dyn ExecutionPlan>> {
    let mut columns = BTreeSet::new();
    for expr in &exprs {
        columns.extend(columns_beside(&expr.expr, functions)?);
    }
    let columns = columns.into_iter().collect::<Vec<_>>();
    let input = provide(input, &columns, functions)?;
    let schema = input.schema();
    let column = |index: usize| -> Arc<dyn PhysicalExpr> {
        Arc::new(Column::new(schema.field(index).name(), index))
    };
    let exprs = exprs
        .into_iter()
        .map(|expr| {
            let replaced = expr.expr.transform_down(|node| {
                if let Some(index) = functions.iter().position(|known| known.expr.eq(&node)) {
                    let computed = column(columns.len() + index);
                    return Ok(Transformed::new(computed, true, TreeNodeRecursion::Jump));
                }
                let Some(old) = node.downcast_ref::<Column>() else {
                    return Ok(Transformed::no(node));
                };
                Ok(match columns.binary_search(&old.index()) {
                    Ok(index) => Transformed::yes(column(index)),
                    Err(_) => Transformed::no(node),
                })
            })?;
            Ok(ProjectionExpr::new(replaced.data, expr.alias))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Arc::new(ProjectionExec::try_new(exprs, input)?))
}

/// A plan that returns the rows of `plan` with its `columns`, in ascending order, and then
/// `functions` of its columns.
fn provide(
    plan: &Arc<dyn ExecutionPlan>,
    columns: &[usize],
    functions: &[Lowered],
) -> Result<Arc<dyn ExecutionPlan>> {
    let (here, below): (Vec<_>, Vec<_>) = functions
        .iter()
        .cloned()
        .partition(|function| function.depth == 0);
    if !here.is_empty() || functions.is_empty() {
        let schema = plan.schema();
        if functions.is_empty() && columns.len() == schema.fields().len() {
            return Ok(Arc::clone(plan));
        }
        let exprs = columns
            .iter()
            .map(|&index| {
                let name = schema.field(index).name();
                ProjectionExpr::new(Arc::new(Column::new(name, index)), name)
            })
            .chain(functions.iter().map(|function| {
                ProjectionExpr::new(Arc::clone(&function.expr), function.name.clone())
            }))
            .collect();
        // Functions to compute further down are inputs of the projection as those here are.
        return if below.is_empty() {
            Ok(Arc::new(ProjectionExec::try_new(exprs, Arc::clone(plan))?))
        } else {
            project(plan, exprs, &below)
        };
    }
    let mut steps = Vec::with_capacity(below.len());
    for function in &below {
        let Some((side, expr)) = step(plan, &function.expr)? else {
            return internal_err!("{} cannot be computed below {}", function.expr, plan.name());
        };
        let depth = function.depth - 1;
        let name = function.name.clone();
        steps.push((side, Lowered { expr, name, depth }));
    }
    match plan.downcast_ref::<HashJoinExec>() {
        Some(join) => provide_join(join, columns, &steps),
        None => provide_projection(plan, columns, steps),
    }
}

/// [`provide`] for a projection, with its functions as those of its input's columns.
fn provide_projection(
    plan: &Arc<dyn ExecutionPlan>,
    columns: &[usize],
    steps: Vec<(usize, Lowered)>,
) -> Result<Arc<dyn ExecutionPlan>> {
    let Some(projection) = plan.downcast_ref::<ProjectionExec>() else {
        return internal_err!("no input of {} to compute at", plan.name());
    };
    let functions = steps.into_iter().map(|(_, function)| function);
    let functions = functions.collect::<Vec<_>>();
    let exprs =
        columns
            .iter()
            .map(|&index| projection.expr()[index].clone())
            .chain(functions.iter().map(|function| {
                ProjectionExpr::new(Arc::clone(&function.expr), function.name.clone())
            }))
            .collect();
    project(projection.input(), exprs, &functions)
}

/// [`provide`] for a join, with its functions as those of the columns of its inputs.
fn provide_join(
    join: &HashJoinExec,
    columns: &[usize],
    steps: &[(usize, Lowered)],
) -> Result<Arc<dyn ExecutionPlan>> {
    let children = [join.left(), join.right()];
    let widths = children.map(|child| child.schema().fields().len());
    let output = columns
        .iter()
        .map(|&index| {
            let index = join.projection.as_ref().map_or(index, |out| out[index]);
            source_of(join, index)
        })
        .collect::<Option<Vec<_>>>();
    let Some(output) = output else {
        return internal_err!("a join without the columns of its inputs");
    };
    // The columns of each input that the join or its output needs: all of one that computes none.
    let mut needed: [BTreeSet<usize>; 2] = Default::default();
    for (side, needed) in needed.iter_mut().enumerate() {
        if steps.iter().all(|(at, _)| *at != side) {
            needed.extend(0..widths[side]);
            continue;
        }
        needed.extend(output.iter().filter(|(at, _)| *at == side).map(|(_, i)| *i));
        for (left, right) in join.on() {
            let key = if side == 0 { left } else { right };
            needed.extend(collect_columns(key).iter().map(Column::index));
        }
        let filtered = join.filter().map_or(&[][..], JoinFilter::column_indices);
        needed.extend(
            filtered
                .iter()
                .filter(|column| usize::from(column.side == JoinSide::Right) == side)
                .map(|column| column.index),
        );
    }
    let needed = needed.map(|needed| needed.into_iter().collect::<Vec<_>>());
    let mut inputs = Vec::with_capacity(2);
    // The column of its new input that each function is.
    let mut computed = vec![0; steps.len()];
    for side in 0..2 {
        let mut functions: Vec<Lowered> = vec![];
        for (position, (at, function)) in steps.iter().enumerate() {
            if *at == side {
                computed[position] = needed[side].len() + functions.len();
                functions.push(function.clone());
            }
        }
        inputs.push(provide(children[side], &needed[side], &functions)?);
    }
    let left = inputs[0].schema().fields().len();
    let single = matches!(
        join.join_type(),
        JoinType::LeftSemi | JoinType::LeftAnti | JoinType::RightSemi | JoinType::RightAnti
    );
    // Every needed column has a place, found by a search of the sorted ones.
    let place = |side: usize, index: usize| needed[side].binary_search(&index).ok();
    let joined = |side: usize, index: usize| if single { index } else { side * left + index };
    let mut projection = Vec::with_capacity(columns.len() + steps.len());
    for (side, index) in output {
        projection.extend(place(side, index).map(|index| joined(side, index)));
    }
    for ((side, _), index) in steps.iter().zip(&computed) {
        projection.push(joined(*side, *index));
    }
    let mut on = Vec::with_capacity(join.on().len());
    for (left, right) in join.on() {
        let (Some(left), Some(right)) = (
            with_columns(left, &inputs[0], |index| place(0, index))?,
            with_columns(right, &inputs[1], |index| place(1, index))?,
        ) else {
            return internal_err!("a join key without its columns");
        };
        on.push((left, right));
    }
    let filter = join.filter().map(|filter| {
        let columns = filter.column_indices().iter().map(|column| {
            let side = usize::from(column.side == JoinSide::Right);
            ColumnIndex {
                index: place(side, column.index).unwrap_or(column.index),
                side: column.side,
            }
        });
        JoinFilter::new(
            Arc::clone(filter.expression()),
            columns.collect(),
            Arc::clone(filter.schema()),
        )
    });
    join.builder()
        .with_new_children(inputs)?
        .with_on(on)
        .with_filter(filter)
        .with_projection(Some(projection))
        .reset_state()
        .build_exec()
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch, StringViewArray};
    use datafusion::arrow::util::pretty::pretty_format_batches;
    use datafusion::common::{NullEquality, ScalarValue};
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::functions::unicode::substr;
    use datafusion::functions_aggregate::sum::sum_udaf;
    use datafusion::logical_expr::Operator;
    use datafusion::physical_expr::ScalarFunctionExpr;
    use datafusion::physical_expr::aggregate::AggregateExprBuilder;
    use datafusion::physical_expr::expressions::{BinaryExpr, Literal};
    use datafusion::physical_optimizer::combine_partial_final_agg::CombinePartialFinalAggregate;
    use datafusion::physical_plan::aggregates::AggregateMode;
    use datafusion::physical_plan::joins::PartitionMode;
    use datafusion::physical_plan::{collect, displayable};
    use datafusion::prelude::SessionContext;

    use super::*;

    fn table(columns: Vec<(&str, ArrayRef)>) -> Arc<dyn ExecutionPlan> {
        let batch = RecordBatch::try_from_iter(columns).unwrap();
        MemorySourceConfig::try_new_exec(&[vec![batch.clone()]], batch.schema(), None).unwrap()
    }

    fn ints(values: impl IntoIterator<Item = i64>) -> ArrayRef {
        Arc::new(Int64Array::from_iter_values(values))
    }

    /// 60 sales of 5 items in 4 stores: `sold`, `store`, `amount` and a `note`.
    fn sales() -> Arc<dyn ExecutionPlan> {
        let notes = (0..60).map(|row| Some(format!("note {row}")));
        table(vec![
            ("sold", ints((0..60).map(|row| row % 5))),
            ("store", ints((0..60).map(|row| row % 4))),
            ("amount", ints(0..60)),
            ("note", Arc::new(StringViewArray::from_iter(notes))),
        ])
    }

    /// `rows` items: `item` and a `title`, one of them NULL.
    fn items(rows: i64) -> Arc<dyn ExecutionPlan> {
        let titles = (0..rows).map(|row| (row != 3).then(|| format!("{row}-title of an item")));
        table(vec![
            ("item", ints(0..rows)),
            ("title", Arc::new(StringViewArray::from_iter(titles))),
        ])
    }

    fn stores() -> Arc<dyn ExecutionPlan> {
        table(vec![("id", ints(0..4)), ("manager", ints(10..14))])
    }

    fn column(plan: &Arc<dyn ExecutionPlan>, name: &str) -> Arc<dyn PhysicalExpr> {
        let index = plan.schema().index_of(name).unwrap();
        Arc::new(Column::new(name, index))
    }

    fn join(
        join_type: JoinType,
        (left, left_key): (Arc<dyn ExecutionPlan>, &str),
        (right, right_key): (Arc<dyn ExecutionPlan>, &str),
        filter: Option<JoinFilter>,
        projection: Option<Vec<usize>>,
    ) -> Arc<dyn ExecutionPlan> {
        let on = vec![(column(&left, left_key), column(&right, right_key))];
        let join = HashJoinExec::try_new(
            left,
            right,
            on,
            filter,
            &join_type,
            projection,
            PartitionMode::CollectLeft,
            NullEquality::NullEqualsNothing,
            false,
        );
        Arc::new(join.unwrap())
    }

    fn part(string: Arc<dyn PhysicalExpr>, plan: &Arc<dyn ExecutionPlan>) -> Arc<dyn PhysicalExpr> {
        part_of(string, 7, plan)
    }

    fn part_of(
        string: Arc<dyn PhysicalExpr>,
        length: i64,
        plan: &Arc<dyn ExecutionPlan>,
    ) -> Arc<dyn PhysicalExpr> {
        let int = |value| Arc::new(Literal::new(ScalarValue::Int64(Some(value)))) as _;
        let args = vec![string, int(1), int(length)];
        let options = Arc::new(ConfigOptions::new());
        Arc::new(ScalarFunctionExpr::try_new(substr(), args, &plan.schema(), options).unwrap())
    }

    /// The `columns` of `plan`, and `function` as `part`.
    fn select(
        plan: Arc<dyn ExecutionPlan>,
        columns: &[&str],
        function: Arc<dyn PhysicalExpr>,
    ) -> Arc<dyn ExecutionPlan> {
        let columns = columns.iter();
        let exprs = columns
            .map(|name| ProjectionExpr::new(column(&plan, name), *name))
            .chain([ProjectionExpr::new(function, "part")])
            .collect::<Vec<_>>();
        Arc::new(ProjectionExec::try_new(exprs, plan).unwrap())
    }

    fn batches(plan: Arc<dyn ExecutionPlan>) -> Vec<RecordBatch> {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let batches = collect(plan, SessionContext::new().task_ctx());
        runtime.block_on(batches).unwrap()
    }

    fn rows(plan: Arc<dyn ExecutionPlan>) -> String {
        let rows = pretty_format_batches(&batches(plan)).unwrap();
        let rows = rows.to_string();
        let mut rows = rows.lines().collect::<Vec<_>>();
        rows.sort_unstable();
        rows.join("\n")
    }

    /// What the rule makes of `plan` if every estimate is right, and its text.
    fn optimize(plan: &Arc<dyn ExecutionPlan>) -> (Arc<dyn ExecutionPlan>, String) {
        let optimized = functions_below_joins(Arc::clone(plan), &|plan| {
            let batches = batches(Arc::clone(plan));
            Ok(Some(batches.iter().map(RecordBatch::num_rows).sum()))
        })
        .unwrap();
        let text = displayable(optimized.as_ref()).indent(false).to_string();
        (optimized, text)
    }

    /// Checks that the rule computes `plan`'s functions below its joins, with the same rows, and
    /// returns the plan it makes.
    fn check_lowered(plan: Arc<dyn ExecutionPlan>) -> String {
        let (lowered, text) = optimize(&plan);
        let joins = text.find("HashJoinExec").unwrap();
        assert!(!text[..joins].contains("substr("), "{text}");
        assert!(text[joins..].contains("substr("), "{text}");
        assert_eq!(lowered.schema(), plan.schema(), "{text}");
        assert_eq!(rows(lowered), rows(plan), "{text}");
        text
    }

    fn check_kept(plan: Arc<dyn ExecutionPlan>) {
        let before = displayable(plan.as_ref()).indent(false).to_string();
        assert_eq!(optimize(&plan).1, before);
    }

    #[test]
    fn a_function_of_a_small_input_is_computed_there() {
        let joined = join(
            JoinType::Inner,
            (items(5), "item"),
            (sales(), "sold"),
            None,
            None,
        );
        let function = part(column(&joined, "title"), &joined);
        let text = check_lowered(select(joined, &["amount"], function));
        // Nothing above needs the title itself, so the join does not carry it.
        let carried = text.lines().filter(|line| line.contains("title@"));
        assert_eq!(carried.count(), 1, "{text}");

        // Something does.
        let joined = join(
            JoinType::Inner,
            (sales(), "sold"),
            (items(5), "item"),
            None,
            Some(vec![5, 2, 4]),
        );
        let function = part(column(&joined, "title"), &joined);
        check_lowered(select(joined, &["title", "item", "amount"], function));
    }

    #[test]
    fn functions_pass_several_joins_and_projections() {
        let inner = join(
            JoinType::Inner,
            (items(5), "item"),
            (sales(), "sold"),
            None,
            Some(vec![1, 3, 4]),
        );
        let renamed = [("amount", "amount"), ("title", "name"), ("store", "place")]
            .map(|(name, alias)| ProjectionExpr::new(column(&inner, name), alias));
        let renamed = ProjectionExec::try_new(renamed.to_vec(), inner).unwrap();
        let outer = join(
            JoinType::Inner,
            (stores(), "id"),
            (Arc::new(renamed), "place"),
            None,
            Some(vec![1, 3, 2]),
        );
        let function = part(column(&outer, "name"), &outer);
        let text = check_lowered(select(outer, &["amount", "manager"], function));
        let below = text.rfind("HashJoinExec").unwrap();
        assert!(text[below..].contains("substr("), "{text}");
    }

    #[test]
    fn joins_keep_their_filters_and_keys() {
        let (left, right) = (items(5), sales());
        // item + amount > 9, with the filter's columns out of order.
        let schema = Arc::new(datafusion::arrow::datatypes::Schema::new(vec![
            right.schema().field(2).clone(),
            left.schema().field(0).clone(),
        ]));
        let sum = BinaryExpr::new(
            Arc::new(Column::new("item", 1)),
            Operator::Plus,
            Arc::new(Column::new("amount", 0)),
        );
        let nine = Arc::new(Literal::new(ScalarValue::Int64(Some(9))));
        let filter = JoinFilter::new(
            Arc::new(BinaryExpr::new(Arc::new(sum), Operator::Gt, nine)),
            vec![
                ColumnIndex {
                    index: 2,
                    side: JoinSide::Right,
                },
                ColumnIndex {
                    index: 0,
                    side: JoinSide::Left,
                },
            ],
            schema,
        );
        let joined = join(
            JoinType::Inner,
            (left, "item"),
            (right, "sold"),
            Some(filter),
            None,
        );
        let function = part(column(&joined, "title"), &joined);
        check_lowered(select(joined, &["store"], function));
    }

    /// `plan`'s rows grouped by `groups`, in two steps, with the sum of its `amount`.
    fn grouped(
        plan: Arc<dyn ExecutionPlan>,
        groups: Vec<(Arc<dyn PhysicalExpr>, &str)>,
    ) -> Arc<dyn ExecutionPlan> {
        let schema = plan.schema();
        let sum = AggregateExprBuilder::new(sum_udaf(), vec![column(&plan, "amount")])
            .schema(Arc::clone(&schema))
            .alias("total")
            .build();
        let sums = vec![Arc::new(sum.unwrap())];
        let groups = groups
            .into_iter()
            .map(|(expr, name)| (expr, name.to_string()));
        let groups = PhysicalGroupBy::new_single(groups.collect());
        let completed = groups.as_final();
        let step = |mode, groups: PhysicalGroupBy, input| -> Arc<dyn ExecutionPlan> {
            let (sums, filters) = (sums.clone(), vec![None]);
            let schema = Arc::clone(&schema);
            Arc::new(AggregateExec::try_new(mode, groups, sums, filters, input, schema).unwrap())
        };
        let partial = step(AggregateMode::Partial, groups, plan);
        step(AggregateMode::Final, completed, partial)
    }

    #[test]
    fn functions_that_rows_are_grouped_by_are_computed_below_joins() {
        let joined = || {
            join(
                JoinType::Inner,
                (items(5), "item"),
                (sales(), "sold"),
                None,
                Some(vec![0, 1, 3, 4]),
            )
        };
        let plan = joined();
        let function = part(column(&plan, "title"), &plan);
        let groups = vec![(function, "part"), (column(&plan, "store"), "store")];
        let plan = grouped(plan, groups);
        let text = check_lowered(Arc::clone(&plan));
        // The joins carry the function in the place of the title, which nothing else reads.
        let carried = text.lines().filter(|line| line.contains("title@"));
        assert_eq!(carried.count(), 1, "{text}");
        // The two steps still combine into one.
        let (lowered, _) = optimize(&plan);
        let combined = CombinePartialFinalAggregate::new()
            .optimize(lowered, &ConfigOptions::new())
            .unwrap();
        let text = displayable(combined.as_ref()).indent(false).to_string();
        assert_eq!(text.matches("AggregateExec").count(), 1, "{text}");
        assert_eq!(rows(combined), rows(plan), "{text}");

        // Something else reads the title.
        let plan = joined();
        let function = part(column(&plan, "title"), &plan);
        let groups = vec![(column(&plan, "title"), "title"), (function, "part")];
        check_lowered(grouped(plan, groups));
    }

    #[test]
    fn functions_that_repeat_too_little_stay() {
        // More items than the join returns rows.
        let joined = join(
            JoinType::Inner,
            (items(50), "item"),
            (sales(), "sold"),
            None,
            None,
        );
        let function = part(column(&joined, "title"), &joined);
        check_kept(select(joined, &["amount"], function));
        // The notes are the sales' own.
        let joined = join(
            JoinType::Inner,
            (items(5), "item"),
            (sales(), "sold"),
            None,
            None,
        );
        let function = part(column(&joined, "note"), &joined);
        check_kept(select(joined, &["amount"], function));
    }

    #[test]
    fn functions_stay_without_estimates() {
        let joined = join(
            JoinType::Inner,
            (items(5), "item"),
            (sales(), "sold"),
            None,
            None,
        );
        let function = part(column(&joined, "title"), &joined);
        let plan = select(joined, &["amount"], function);
        let kept = functions_below_joins(Arc::clone(&plan), &|_| Ok(None)).unwrap();
        assert!(Arc::ptr_eq(&kept, &plan));
    }

    #[test]
    fn functions_that_can_fail_or_see_other_rows_stay() {
        let inner = |join_type| join(join_type, (items(5), "item"), (sales(), "sold"), None, None);
        let joined = inner(JoinType::Inner);
        let function = part_of(column(&joined, "title"), -1, &joined);
        check_kept(select(joined, &["amount"], function));
        // A right join adds NULLs for the items, and a function may have a value for them.
        let joined = inner(JoinType::Right);
        let function = part(column(&joined, "title"), &joined);
        check_kept(select(joined, &["amount"], function));
        // A left join returns every item.
        let joined = inner(JoinType::Left);
        let function = part(column(&joined, "title"), &joined);
        check_lowered(select(joined, &["amount"], function));
    }
}
