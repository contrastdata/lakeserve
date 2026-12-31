//! Joins whose duplicate rows nothing above them counts: inner joins that become semi joins, and
//! the filtering inputs of semi joins deduplicated before the join.
//!
//! Some inputs matter only by the distinct rows of some of their columns: the input of an
//! aggregation whose aggregates ignore duplicates (`SELECT DISTINCT`, a `GROUP BY` with no
//! aggregates or only `MIN`, `MAX` and `DISTINCT` aggregates), and the side of a semi or anti join
//! that only filters the other, which an `INTERSECT`, `EXCEPT`, `IN` or `EXISTS` is planned as. In
//! such an input:
//!
//! - An inner join of which the rows above read the columns of one side only becomes a semi join
//!   that keeps that side: it returns each of its rows that has a match once, instead of once per
//!   match. `SELECT DISTINCT i_brand_id FROM store_sales JOIN item ON ss_item_sk = i_item_sk`
//!   then returns each item sold once rather than each sale, and the aggregation above
//!   deduplicates the items instead of every sale (TPC-DS q14's `INTERSECT` of three such
//!   branches). DataFusion's `EliminateJoin` makes this rewrite in the logical plan, in the order
//!   the query joins its tables, where the join with `item` is often under the join with
//!   `date_dim` and reads columns of both; this rule makes it in the order that join selection
//!   chose. The join keeps its inputs, its build side and its mode, and returns fewer rows than
//!   the inner join, never more. A broadcast join that would keep its build side stays an inner
//!   join, since a cluster cannot split the probe side of a join that returns its build side
//!   over workers; under an aggregation, its probe side, of which it reads only the keys, is
//!   deduplicated in each partition by a partial aggregation, which the aggregation above
//!   finishes and which stops aggregating where it does not reduce.
//! - The filtering side of a semi or anti join that is shuffled to it, or collected as its build
//!   side, is deduplicated on the keys the join reads: a partial aggregation drops the duplicates
//!   of each partition before the shuffle, and a final one those left after it, where the join
//!   would have hashed them. Only distinct keys cross the network and fill the join's table, as
//!   CockroachDB deduplicates both inputs of a set operation, on each node first. The partial
//!   aggregation stops aggregating a partition that it does not reduce
//!   (`datafusion.execution.skip_partial_aggregation_probe_ratio_threshold`). The rewrite applies
//!   where statistics count at least two rows for each distinct key, for at least
//!   [`MIN_DEDUPLICATED_ROWS`] rows, as Spark's proposed `DeduplicateRightSideOfLeftSemiAntiJoin`
//!   (SPARK-36245) required a distinct right side three times smaller.
//!
//! A function that returns another value on each call, such as `random()`, returns as many
//! values as there are rows: no join under it, or under an aggregation over it, is rewritten.
//!
//! Runs after join selection, which chooses the joins' build sides and modes, and before
//! distribution enforcement, which places the shuffles under the joins and the final
//! aggregations.

use std::collections::BTreeSet;
use std::sync::Arc;

use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::common::{JoinSide, JoinType, Result, internal_datafusion_err};
use datafusion::config::ConfigOptions;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_expr::{PhysicalExpr, PhysicalExprRef};
use datafusion::physical_optimizer::{
    ConfigOnlyContext, PhysicalOptimizerContext, PhysicalOptimizerRule,
};
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy};
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::utils::{ColumnIndex, JoinFilter};
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::{ChildrenPropertiesMode, ExecutionPlan, ReplaceChildrenOptions};
use lakeserve_common_datafusion::input_file::is_volatile;
use lakeserve_physical_optimizer::statistics::{SessionStatistics, session_statistics};

use crate::options::LakeserveOptions;

/// The fewest rows an input must be estimated to have for its duplicates to be removed before a
/// join: below it, what the join and the shuffle save is small.
const MIN_DEDUPLICATED_ROWS: usize = 1_000_000;
/// The fewest rows that statistics must estimate for each distinct key of an input for its
/// duplicates to be removed before a join.
const MIN_REDUCTION: usize = 2;

/// The rewrite described in the module documentation.
#[derive(Debug, Default)]
pub struct DuplicateInsensitiveJoins;

impl PhysicalOptimizerRule for DuplicateInsensitiveJoins {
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
        let options = LakeserveOptions::of(context.config_options())?;
        if !options.optimizer.duplicate_insensitive_joins {
            return Ok(plan);
        }
        let statistics = session_statistics(context);
        // Top down: the semi joins that an aggregation's input makes are then deduplicated on
        // the way down.
        plan.transform_down(|node| {
            let rewritten = if let Some(aggregate) = node.downcast_ref::<AggregateExec>() {
                reduce_aggregate_input(aggregate, &statistics)?
            } else if let Some(join) = node.downcast_ref::<HashJoinExec>() {
                reduce_filtering_side(join, &statistics)?
            } else {
                None
            };
            Ok(match rewritten {
                Some(plan) => Transformed::yes(plan),
                None => Transformed::no(node),
            })
        })
        .data()
    }

    fn name(&self) -> &str {
        "DuplicateInsensitiveJoins"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// What the reduction of an input that ignores duplicates may do.
struct Context<'a> {
    statistics: &'a SessionStatistics<'a>,
    /// Whether an aggregation above the input finishes the states of a partial aggregation added
    /// in it: what a partial aggregation returns depends on how its rows arrive, and only the
    /// aggregation that finishes it makes rows that follow from its input.
    finished_above: bool,
}

/// Whether the result of `aggregate`, which reads rows, does not depend on how many times a row of
/// its input repeats.
pub(super) fn ignores_duplicates(aggregate: &AggregateExec) -> bool {
    // A final aggregation merges states: its input is the partial aggregation, reduced already.
    if !matches!(
        aggregate.mode(),
        AggregateMode::Partial | AggregateMode::Single | AggregateMode::SinglePartitioned
    ) || !aggregate.aggr_expr().iter().all(|aggregate| {
        aggregate.order_bys().is_empty()
            && (aggregate.is_distinct()
                || matches!(
                    aggregate.fun().name(),
                    "min" | "max" | "bool_and" | "bool_or"
                ))
    }) {
        return false;
    }
    // A function that returns another value on each call returns as many values as it is
    // called: how many times a row repeats then counts.
    !aggregate
        .group_expr()
        .expr()
        .iter()
        .any(|(expr, _)| is_volatile(expr))
        && !aggregate
            .aggr_expr()
            .iter()
            .any(|aggregate| aggregate.expressions().iter().any(is_volatile))
        && !aggregate.filter_expr().iter().flatten().any(is_volatile)
}

/// `aggregate` with the joins of its input reduced, if its result does not depend on how many
/// times a row of its input repeats.
fn reduce_aggregate_input(
    aggregate: &AggregateExec,
    statistics: &SessionStatistics<'_>,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    if !ignores_duplicates(aggregate) {
        return Ok(None);
    }
    let input = aggregate.input();
    // Every column of the input is kept, so that the aggregation's input schema stays as it is.
    let all = (0..input.schema().fields().len()).collect();
    // The aggregation, or the final one above a partial one, finishes what a partial
    // aggregation added under it starts.
    let context = Context {
        statistics,
        finished_above: true,
    };
    let Some(reduced) = reduce(input, &all, &context)? else {
        return Ok(None);
    };
    if !reduced.is_identity(all.len()) {
        return Ok(None);
    }
    Arc::new(aggregate.clone())
        .replace_children(vec![reduced.plan], recompute())
        .map(Some)
}

/// `join` with its filtering side reduced and deduplicated, if it is a semi or anti join.
fn reduce_filtering_side(
    join: &HashJoinExec,
    statistics: &SessionStatistics<'_>,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    let filtering = match join.join_type() {
        JoinType::LeftSemi | JoinType::LeftAnti => JoinSide::Right,
        JoinType::RightSemi | JoinType::RightAnti => JoinSide::Left,
        _ => return Ok(None),
    };
    if join.fetch().is_some() || has_volatile_expressions(join) {
        return Ok(None);
    }
    let input = side(join, filtering);
    let context = Context {
        statistics,
        // The semi join above passes on, with its own rows, the states of a partial
        // aggregation, which nothing finishes.
        finished_above: false,
    };
    let reduced = reduce(input, &read_columns(join, filtering), &context)?;
    let (mut input, map) = match reduced {
        Some(reduced) => (reduced.plan, reduced.map),
        None => (Arc::clone(input), identity(input.schema().fields().len())),
    };
    let mut changed = !Arc::ptr_eq(&input, side(join, filtering));
    let left_map = side_map(join, JoinSide::Left, filtering, &map);
    let right_map = side_map(join, JoinSide::Right, filtering, &map);
    let mut on = remapped_keys(join, &left_map, &right_map, filtering, &input)?;
    let mut filter = remapped_filter(join, &left_map, &right_map)?;
    if let Some((distinct, keys, filter_map)) =
        distinct_filtering_side(join, filtering, &input, &on, filter.as_ref(), statistics)?
    {
        input = distinct;
        for (pair, key) in on.iter_mut().zip(keys) {
            match filtering {
                JoinSide::Left => pair.0 = key,
                _ => pair.1 = key,
            }
        }
        if let Some(filter) = filter.as_mut() {
            *filter = JoinFilter::new(
                Arc::clone(filter.expression()),
                filter
                    .column_indices()
                    .iter()
                    .map(|column| match column.side == filtering {
                        true => ColumnIndex {
                            index: filter_map[column.index],
                            side: column.side,
                        },
                        false => column.clone(),
                    })
                    .collect(),
                Arc::clone(filter.schema()),
            );
        }
        changed = true;
    }
    if !changed {
        return Ok(None);
    }
    let (left, right) = match filtering {
        JoinSide::Left => (input, Arc::clone(join.right())),
        _ => (Arc::clone(join.left()), input),
    };
    // A semi or anti join returns the columns of its other side, which kept their places.
    join.builder()
        .with_on(on)
        .with_filter(filter)
        .with_new_children(vec![left, right])?
        .reset_state()
        .build_exec()
        .map(Some)
}

/// The input of `join` on `side`.
fn side(join: &HashJoinExec, side: JoinSide) -> &Arc<dyn ExecutionPlan> {
    match side {
        JoinSide::Left => join.left(),
        _ => join.right(),
    }
}

/// Where the columns of the input of `join` on `side` went: as `map` tells for the `changed`
/// side, and nowhere else.
fn side_map(
    join: &HashJoinExec,
    side_of: JoinSide,
    changed: JoinSide,
    map: &[Option<usize>],
) -> Vec<Option<usize>> {
    match side_of == changed {
        true => map.to_vec(),
        false => identity(side(join, side_of).schema().fields().len()),
    }
}

/// The keys of `join` with the columns of its `changed` input, now `input`, moved as the maps
/// tell.
fn remapped_keys(
    join: &HashJoinExec,
    left_map: &[Option<usize>],
    right_map: &[Option<usize>],
    changed: JoinSide,
    input: &Arc<dyn ExecutionPlan>,
) -> Result<Vec<(PhysicalExprRef, PhysicalExprRef)>> {
    join.on()
        .iter()
        .map(|(left, right)| {
            let left = match changed {
                JoinSide::Left => remap(left, left_map, input)?,
                _ => Some(Arc::clone(left)),
            };
            let right = match changed {
                JoinSide::Left => Some(Arc::clone(right)),
                _ => remap(right, right_map, input)?,
            };
            match (left, right) {
                (Some(left), Some(right)) => Ok((left, right)),
                _ => Err(internal_datafusion_err!("a join key's column was removed")),
            }
        })
        .collect()
}

/// The filter of `join` with the columns of its inputs moved as the maps tell.
fn remapped_filter(
    join: &HashJoinExec,
    left_map: &[Option<usize>],
    right_map: &[Option<usize>],
) -> Result<Option<JoinFilter>> {
    let Some(filter) = join.filter() else {
        return Ok(None);
    };
    let column_indices = filter
        .column_indices()
        .iter()
        .map(|column| {
            let map = match column.side {
                JoinSide::Left => left_map,
                _ => right_map,
            };
            map.get(column.index)
                .copied()
                .flatten()
                .map(|index| ColumnIndex {
                    index,
                    side: column.side,
                })
                .ok_or_else(|| internal_datafusion_err!("a join filter's column was removed"))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Some(JoinFilter::new(
        Arc::clone(filter.expression()),
        column_indices,
        Arc::clone(filter.schema()),
    )))
}

/// A filtering side made distinct: its plan, the join's keys on it, and where each column that
/// the join's filter reads of the side went.
type DistinctSide = (Arc<dyn ExecutionPlan>, Vec<PhysicalExprRef>, Vec<usize>);

/// The filtering side `input` of `join` made distinct on the keys `on` and the columns `filter`
/// reads, by a partial and a final aggregation, if it is shuffled or collected and statistics
/// show it worth it: the aggregation, the join's keys on that side, and where each column the
/// filter reads of it went.
fn distinct_filtering_side(
    join: &HashJoinExec,
    filtering: JoinSide,
    input: &Arc<dyn ExecutionPlan>,
    on: &[(PhysicalExprRef, PhysicalExprRef)],
    filter: Option<&JoinFilter>,
    statistics: &SessionStatistics<'_>,
) -> Result<Option<DistinctSide>> {
    if join.null_aware {
        return Ok(None);
    }
    let keys = on
        .iter()
        .map(|(left, right)| match filtering {
            JoinSide::Left => Arc::clone(left),
            _ => Arc::clone(right),
        })
        .collect::<Vec<_>>();
    let filter_columns = filter
        .map(|filter| {
            filter
                .column_indices()
                .iter()
                .filter(|column| column.side == filtering)
                .map(|column| column.index)
                .collect::<BTreeSet<_>>()
        })
        .unwrap_or_default();
    let mode = match join.partition_mode() {
        // The final aggregation's partitions, hashed by its groups, are the join's only if
        // they are its keys.
        PartitionMode::Partitioned if filter_columns.is_empty() => AggregateMode::FinalPartitioned,
        PartitionMode::CollectLeft if filtering == JoinSide::Left => AggregateMode::Final,
        _ => return Ok(None),
    };
    // Two keys that are one expression would make two groups of one name.
    let distinct_keys = keys
        .iter()
        .map(|key| key.to_string())
        .collect::<BTreeSet<_>>();
    if keys.is_empty() || distinct_keys.len() != keys.len() {
        return Ok(None);
    }
    if distinct_on(input, &keys, &filter_columns)
        || !reduces(input, &keys, &filter_columns, statistics, false)?
    {
        return Ok(None);
    }
    let schema = input.schema();
    let mut groups = keys
        .iter()
        .enumerate()
        .map(|(index, key)| (Arc::clone(key), format!("__distinct_key_{index}")))
        .collect::<Vec<_>>();
    let mut filter_map = vec![0; schema.fields().len()];
    for &column in &filter_columns {
        filter_map[column] = groups.len();
        let name = schema.field(column).name().clone();
        groups.push((Arc::new(Column::new(&name, column)) as _, name));
    }
    let group_by = PhysicalGroupBy::new_single(groups);
    let partial = Arc::new(AggregateExec::try_new(
        AggregateMode::Partial,
        group_by.clone(),
        vec![],
        vec![],
        Arc::clone(input),
        Arc::clone(&schema),
    )?);
    let distinct = Arc::new(AggregateExec::try_new(
        mode,
        group_by.as_final(),
        vec![],
        vec![],
        partial,
        Arc::clone(&schema),
    )?);
    let new_keys = (0..keys.len())
        .map(|index| {
            Arc::new(Column::new(&format!("__distinct_key_{index}"), index)) as PhysicalExprRef
        })
        .collect();
    Ok(Some((distinct, new_keys, filter_map)))
}

/// Whether statistics estimate at least [`MIN_DEDUPLICATED_ROWS`] rows of `input` and at least
/// [`MIN_REDUCTION`] of them for each distinct value of the `keys` and columns `columns`
/// together. Without a distinct count, `unknown`.
fn reduces(
    input: &Arc<dyn ExecutionPlan>,
    keys: &[PhysicalExprRef],
    columns: &BTreeSet<usize>,
    statistics: &SessionStatistics<'_>,
    unknown: bool,
) -> Result<bool> {
    let estimate = statistics.compute(input.as_ref())?;
    let Some(&rows) = estimate.num_rows.get_value() else {
        return Ok(unknown);
    };
    if rows < MIN_DEDUPLICATED_ROWS {
        return Ok(false);
    }
    let mut groups: usize = 1;
    let key_columns = keys
        .iter()
        .map(|key| key.downcast_ref::<Column>().map(Column::index));
    for column in key_columns.chain(columns.iter().copied().map(Some)) {
        let distinct = column.and_then(|column| {
            estimate
                .column_statistics
                .get(column)
                .and_then(|statistics| statistics.distinct_count.get_value())
                .copied()
        });
        match distinct {
            Some(distinct) => groups = groups.saturating_mul(distinct.max(1)),
            None => return Ok(unknown),
        }
    }
    Ok(groups.saturating_mul(MIN_REDUCTION) <= rows)
}

/// Whether the rows of `plan` are distinct on the `keys` and columns `columns` together: it is an
/// aggregation, read through projections, filters and sorts of columns, grouped by some of them.
fn distinct_on(
    plan: &Arc<dyn ExecutionPlan>,
    keys: &[PhysicalExprRef],
    columns: &BTreeSet<usize>,
) -> bool {
    let key_columns = keys
        .iter()
        .map(|key| key.downcast_ref::<Column>().map(Column::index))
        .collect::<Option<BTreeSet<_>>>();
    let Some(mut key_columns) = key_columns else {
        return false;
    };
    key_columns.extend(columns);
    distinct_on_columns(plan, &key_columns)
}

fn distinct_on_columns(plan: &Arc<dyn ExecutionPlan>, columns: &BTreeSet<usize>) -> bool {
    if let Some(aggregate) = plan.downcast_ref::<AggregateExec>() {
        let groups = aggregate.group_expr();
        return !matches!(aggregate.mode(), AggregateMode::Partial)
            && groups.is_single()
            && !groups.expr().is_empty()
            && (0..groups.expr().len()).all(|group| columns.contains(&group));
    }
    if let Some(projection) = plan.downcast_ref::<ProjectionExec>() {
        let input = columns
            .iter()
            .map(|&column| {
                projection.expr()[column]
                    .expr
                    .downcast_ref::<Column>()
                    .map(Column::index)
            })
            .collect::<Option<BTreeSet<_>>>();
        return input.is_some_and(|input| distinct_on_columns(projection.input(), &input));
    }
    if let Some(join) = plan.downcast_ref::<HashJoinExec>() {
        // A semi or anti join returns some of the rows of one input, as they are.
        let kept = match join.join_type() {
            JoinType::LeftSemi | JoinType::LeftAnti => JoinSide::Left,
            JoinType::RightSemi | JoinType::RightAnti => JoinSide::Right,
            _ => return false,
        };
        let input = match join.projection.as_deref() {
            Some(projection) => columns.iter().map(|&column| projection[column]).collect(),
            None => columns.clone(),
        };
        return distinct_on_columns(side(join, kept), &input);
    }
    if let Some(filter) = plan.downcast_ref::<FilterExec>() {
        let input = match filter.projection() {
            Some(projection) => columns.iter().map(|&column| projection[column]).collect(),
            None => columns.clone(),
        };
        return distinct_on_columns(filter.input(), &input);
    }
    match plan.children().as_slice() {
        [input] if plan.is::<SortExec>() || plan.is::<RepartitionExec>() => {
            distinct_on_columns(input, columns)
        }
        _ => false,
    }
}

/// A plan reduced under a context that ignores duplicates, and where each column of the plan it
/// replaces went: `None` for a column that nothing reads any more.
struct Reduced {
    plan: Arc<dyn ExecutionPlan>,
    map: Vec<Option<usize>>,
}

impl Reduced {
    fn is_identity(&self, columns: usize) -> bool {
        self.map.len() == columns
            && self
                .map
                .iter()
                .enumerate()
                .all(|(index, column)| *column == Some(index))
    }
}

fn identity(columns: usize) -> Vec<Option<usize>> {
    (0..columns).map(Some).collect()
}

/// `plan` with its inner joins that only filter made semi joins, where only the distinct values
/// of its columns `needed` matter above it; `None` if nothing changes. The columns `needed` keep
/// their order; the others may go.
fn reduce(
    plan: &Arc<dyn ExecutionPlan>,
    needed: &BTreeSet<usize>,
    context: &Context<'_>,
) -> Result<Option<Reduced>> {
    if has_volatile_expressions(plan.as_ref()) {
        return Ok(None);
    }
    if let Some(join) = plan.downcast_ref::<HashJoinExec>() {
        return reduce_join(join, needed, context);
    }
    if let Some(projection) = plan.downcast_ref::<ProjectionExec>() {
        return reduce_projection(projection, needed, context);
    }
    // Operators that return some of their input's rows, as they are, in any order: reduced
    // with all their input's columns, so that they are kept as they are.
    let passes = plan.is::<FilterExec>()
        || plan.is::<RepartitionExec>()
        || plan
            .downcast_ref::<SortExec>()
            .is_some_and(|sort| sort.fetch().is_none());
    let children = plan.children();
    let [input] = children.as_slice() else {
        return Ok(None);
    };
    if !passes {
        return Ok(None);
    }
    let columns = input.schema().fields().len();
    let all = (0..columns).collect();
    match reduce(input, &all, context)? {
        Some(reduced) if reduced.is_identity(columns) => Ok(Some(Reduced {
            plan: Arc::clone(plan).replace_children(vec![reduced.plan], recompute())?,
            map: identity(plan.schema().fields().len()),
        })),
        _ => Ok(None),
    }
}

/// Whether `plan` evaluates a function that returns another value on each call, which a row
/// that repeats calls again.
fn has_volatile_expressions(plan: &dyn ExecutionPlan) -> bool {
    if let Some(projection) = plan.downcast_ref::<ProjectionExec>() {
        return projection.expr().iter().any(|expr| is_volatile(&expr.expr));
    }
    if let Some(filter) = plan.downcast_ref::<FilterExec>() {
        return is_volatile(filter.predicate());
    }
    if let Some(join) = plan.downcast_ref::<HashJoinExec>() {
        return join
            .filter()
            .is_some_and(|filter| is_volatile(filter.expression()))
            || join
                .on()
                .iter()
                .any(|(left, right)| is_volatile(left) || is_volatile(right));
    }
    false
}

fn reduce_projection(
    projection: &ProjectionExec,
    needed: &BTreeSet<usize>,
    context: &Context<'_>,
) -> Result<Option<Reduced>> {
    let exprs = projection.expr();
    let input_needed = needed
        .iter()
        .flat_map(|&index| collect_columns(&exprs[index].expr))
        .map(|column| column.index())
        .collect::<BTreeSet<_>>();
    let reduced = reduce(projection.input(), &input_needed, context)?;
    if reduced.is_none() && needed.len() == exprs.len() {
        return Ok(None);
    }
    let (input, input_map) = match reduced {
        Some(reduced) => (reduced.plan, reduced.map),
        None => (
            Arc::clone(projection.input()),
            identity(projection.input().schema().fields().len()),
        ),
    };
    let mut map = vec![None; exprs.len()];
    let mut kept = Vec::with_capacity(needed.len());
    for &index in needed {
        let Some(expr) = remap(&exprs[index].expr, &input_map, &input)? else {
            return Ok(None);
        };
        map[index] = Some(kept.len());
        kept.push(ProjectionExpr {
            expr,
            alias: exprs[index].alias.clone(),
        });
    }
    Ok(Some(Reduced {
        plan: Arc::new(ProjectionExec::try_new(kept, input)?),
        map,
    }))
}

/// An inner join whose needed columns are those of one input becomes a semi join on that input.
/// The inputs of a join under a context that ignores duplicates ignore them too, on the columns
/// that the join reads of them and returns.
fn reduce_join(
    join: &HashJoinExec,
    needed: &BTreeSet<usize>,
    context: &Context<'_>,
) -> Result<Option<Reduced>> {
    if join.fetch().is_some() {
        return Ok(None);
    }
    let left_columns = join.left().schema().fields().len();
    // The needed columns of the join's own output, before its projection.
    let joined = needed
        .iter()
        .map(|&index| match join.projection.as_deref() {
            Some(projection) => projection[index],
            None => index,
        })
        .collect::<Vec<_>>();
    // Whether the join's probe side, of which it reads only the keys, may be deduplicated.
    let mut probe_keys_only = false;
    let join_type = match join.join_type() {
        JoinType::Inner if join.null_aware => return Ok(None),
        JoinType::Inner => {
            let from_left = joined.iter().all(|&index| index < left_columns);
            let from_right = joined.iter().all(|&index| index >= left_columns);
            if joined.is_empty() {
                JoinType::Inner
            } else if from_right {
                JoinType::RightSemi
            } else if from_left && join.partition_mode() == &PartitionMode::Partitioned {
                JoinType::LeftSemi
            } else {
                // A broadcast join that returns its build side would be partitioned on a
                // cluster: it stays an inner join.
                probe_keys_only = from_left && context.finished_above;
                JoinType::Inner
            }
        }
        join_type @ (JoinType::LeftSemi
        | JoinType::LeftAnti
        | JoinType::RightSemi
        | JoinType::RightAnti) => *join_type,
        _ => return Ok(None),
    };
    // The columns of each input that the join returns and reads.
    let mut left_needed = BTreeSet::new();
    let mut right_needed = BTreeSet::new();
    for &index in &joined {
        match join.join_type() {
            JoinType::Inner if index < left_columns => left_needed.insert(index),
            JoinType::Inner => right_needed.insert(index - left_columns),
            JoinType::LeftSemi | JoinType::LeftAnti => left_needed.insert(index),
            _ => right_needed.insert(index),
        };
    }
    left_needed.extend(read_columns(join, JoinSide::Left));
    right_needed.extend(read_columns(join, JoinSide::Right));
    let left = reduce(join.left(), &left_needed, context)?;
    let right = reduce(join.right(), &right_needed, context)?;
    let (left, left_map) = match left {
        Some(reduced) => (reduced.plan, reduced.map),
        None => (Arc::clone(join.left()), identity(left_columns)),
    };
    let (mut right, mut right_map) = match right {
        Some(reduced) => (reduced.plan, reduced.map),
        None => (
            Arc::clone(join.right()),
            identity(join.right().schema().fields().len()),
        ),
    };
    let mut deduplicated = false;
    if probe_keys_only {
        let read = right_needed
            .iter()
            .filter_map(|&column| right_map[column])
            .collect::<BTreeSet<_>>();
        if !distinct_on_columns(&right, &read)
            && reduces(&right, &[], &read, context.statistics, true)?
        {
            let partial = partially_deduplicated(&right, &read)?;
            right = partial.plan;
            right_map = right_map
                .iter()
                .map(|column| column.and_then(|column| partial.map[column]))
                .collect();
            deduplicated = true;
        }
    }
    if !deduplicated
        && Arc::ptr_eq(&left, join.left())
        && Arc::ptr_eq(&right, join.right())
        && join_type == *join.join_type()
    {
        return Ok(None);
    }
    let plan = rebuild_join(join, join_type, left, right, &left_map, &right_map, &joined)?;
    // The join now returns the needed columns, in order, and no others.
    let mut map = vec![None; join.schema().fields().len()];
    for (position, &index) in needed.iter().enumerate() {
        map[index] = Some(position);
    }
    Ok(Some(Reduced { plan, map }))
}

/// `input` under a partial aggregation grouped by its columns `columns`, which drops the
/// duplicates of each partition, with where each column of `input` went.
fn partially_deduplicated(
    input: &Arc<dyn ExecutionPlan>,
    columns: &BTreeSet<usize>,
) -> Result<Reduced> {
    let schema = input.schema();
    let mut map = vec![None; schema.fields().len()];
    let groups = columns
        .iter()
        .enumerate()
        .map(|(position, &column)| {
            map[column] = Some(position);
            let name = schema.field(column).name().clone();
            (
                Arc::new(Column::new(&name, column)) as Arc<dyn PhysicalExpr>,
                name,
            )
        })
        .collect();
    let aggregate = AggregateExec::try_new(
        AggregateMode::Partial,
        PhysicalGroupBy::new_single(groups),
        vec![],
        vec![],
        Arc::clone(input),
        Arc::clone(&schema),
    )?;
    Ok(Reduced {
        plan: Arc::new(aggregate),
        map,
    })
}

/// The columns of the input on `side` of `join` that its keys and filter read.
fn read_columns(join: &HashJoinExec, side: JoinSide) -> BTreeSet<usize> {
    let mut columns = join
        .on()
        .iter()
        .flat_map(|(left, right)| {
            collect_columns(match side {
                JoinSide::Left => left,
                _ => right,
            })
        })
        .map(|column| column.index())
        .collect::<BTreeSet<_>>();
    if let Some(filter) = join.filter() {
        columns.extend(
            filter
                .column_indices()
                .iter()
                .filter(|column| column.side == side)
                .map(|column| column.index),
        );
    }
    columns
}

/// `join` as a `join_type` join of `left` and `right`, whose columns moved as `left_map` and
/// `right_map` tell, that returns the columns `returned` of its output before its projection,
/// in order.
fn rebuild_join(
    join: &HashJoinExec,
    join_type: JoinType,
    left: Arc<dyn ExecutionPlan>,
    right: Arc<dyn ExecutionPlan>,
    left_map: &[Option<usize>],
    right_map: &[Option<usize>],
    returned: &[usize],
) -> Result<Arc<dyn ExecutionPlan>> {
    let on = join
        .on()
        .iter()
        .map(
            |(l, r)| match (remap(l, left_map, &left)?, remap(r, right_map, &right)?) {
                (Some(l), Some(r)) => Ok((l, r)),
                _ => Err(internal_datafusion_err!("a join key's column was removed")),
            },
        )
        .collect::<Result<Vec<(PhysicalExprRef, PhysicalExprRef)>>>()?;
    let filter = remapped_filter(join, left_map, right_map)?;
    // Where each column of the join's output before its projection is now.
    let old_left_columns = left_map.len();
    let new_left_columns = left.schema().fields().len();
    let joined = |index: usize| -> Option<usize> {
        match join.join_type() {
            JoinType::Inner if index < old_left_columns => match join_type {
                JoinType::RightSemi => None,
                _ => left_map[index],
            },
            JoinType::Inner => {
                let right = right_map[index - old_left_columns]?;
                match join_type {
                    JoinType::RightSemi => Some(right),
                    JoinType::LeftSemi => None,
                    _ => Some(new_left_columns + right),
                }
            }
            JoinType::LeftSemi | JoinType::LeftAnti => left_map[index],
            _ => right_map[index],
        }
    };
    let projection = returned
        .iter()
        .map(|&index| joined(index))
        .collect::<Option<Vec<_>>>()
        .ok_or_else(|| internal_datafusion_err!("a column the join returns was removed"))?;
    // All the columns of the join's output, in order, need no projection.
    let output_columns = match join_type {
        JoinType::LeftSemi | JoinType::LeftAnti => new_left_columns,
        JoinType::RightSemi | JoinType::RightAnti => right.schema().fields().len(),
        _ => new_left_columns + right.schema().fields().len(),
    };
    let projection = (join.projection.is_some()
        || !projection.iter().copied().eq(0..output_columns))
    .then_some(projection);
    join.builder()
        .with_type(join_type)
        .with_on(on)
        .with_filter(filter)
        .with_projection(projection)
        .with_new_children(vec![left, right])?
        .reset_state()
        .build_exec()
}

/// `expr` with each column moved as `map` tells, into `input`; `None` if a column was removed.
fn remap(
    expr: &Arc<dyn PhysicalExpr>,
    map: &[Option<usize>],
    input: &Arc<dyn ExecutionPlan>,
) -> Result<Option<Arc<dyn PhysicalExpr>>> {
    let schema = input.schema();
    let mut removed = false;
    let expr = Arc::clone(expr)
        .transform(|expr| {
            let Some(column) = expr.downcast_ref::<Column>() else {
                return Ok(Transformed::no(expr));
            };
            match map.get(column.index()).copied().flatten() {
                Some(index) => Ok(Transformed::yes(Arc::new(Column::new(
                    schema.field(index).name(),
                    index,
                ))
                    as Arc<dyn PhysicalExpr>)),
                None => {
                    removed = true;
                    Ok(Transformed::no(expr))
                }
            }
        })
        .data()?;
    Ok((!removed).then_some(expr))
}

fn recompute() -> ReplaceChildrenOptions {
    ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute)
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::arrow::array::{Int64Array, RecordBatch};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::util::pretty::pretty_format_batches;
    use datafusion::common::stats::Precision;
    use datafusion::common::{ColumnStatistics, Statistics};
    use datafusion::datasource::MemTable;
    use datafusion::execution::SessionStateBuilder;
    use datafusion::functions_aggregate::expr_fn::{count, max, min, sum};
    use datafusion::logical_expr::{Expr, col, lit};
    use datafusion::optimizer::Optimizer;
    use datafusion::physical_plan::operator_statistics::{
        ExtendedStatistics, StatisticsProvider, StatisticsRegistry, StatisticsResult,
    };
    use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};
    use datafusion::physical_plan::{collect, displayable};
    use datafusion::prelude::{DataFrame, SessionConfig, SessionContext};
    use lakeserve_physical_optimizer::statistics::{
        ConjunctStatisticsProvider, EquiJoinStatisticsProvider, ExpressionStatisticsProvider,
        GroupStatisticsProvider, InputStatisticsProvider,
    };
    use lakeserve_physical_optimizer::{PhysicalOptimizerOptions, get_physical_optimizers};
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};

    use super::*;
    use crate::options::default_session_options;

    const PARTITIONS: usize = 4;

    /// Estimates each scan at many more rows than it has, with few distinct values in each
    /// column, so that the rule deduplicates inputs of any size: a table of fewer than 100 rows,
    /// as a dimension, small enough to broadcast, and a larger one, as a fact table, large enough
    /// to deduplicate.
    #[derive(Debug)]
    struct ManyDuplicates;

    impl StatisticsProvider for ManyDuplicates {
        fn compute_statistics(
            &self,
            plan: &dyn ExecutionPlan,
            _: &[ExtendedStatistics],
        ) -> Result<StatisticsResult> {
            if !plan.children().is_empty() {
                return Ok(StatisticsResult::Delegate);
            }
            let rows = StatisticsContext::new()
                .compute(plan, &StatisticsArgs::new())?
                .num_rows
                .get_value()
                .copied()
                .unwrap_or_default();
            let rows = match rows < 100 {
                true => rows * 1000,
                false => rows * 10_000,
            };
            let columns = plan.schema().fields().len();
            let statistics = Statistics {
                num_rows: Precision::Inexact(rows),
                total_byte_size: Precision::Absent,
                column_statistics: vec![
                    ColumnStatistics {
                        distinct_count: Precision::Inexact(10),
                        ..ColumnStatistics::new_unknown()
                    };
                    columns
                ],
            };
            Ok(StatisticsResult::Computed(ExtendedStatistics::new_arc(
                Arc::new(statistics),
            )))
        }
    }

    /// A session with the rule on or off where a server runs it, whose joins are partitioned
    /// unless `broadcast`. Its logical rules leave inner joins under a `DISTINCT` as they are, as
    /// they are left where the joins are in another order than the one join reordering chooses
    /// (DataFusion's `EliminateJoin` makes semi joins of those it can in the logical order).
    fn session(on: bool, broadcast: bool) -> SessionContext {
        let mut options = default_session_options();
        options
            .set(
                "lakeserve.optimizer.duplicate_insensitive_joins",
                &on.to_string(),
            )
            .unwrap();
        options.optimizer.use_statistics_registry = true;
        // Each join builds on its left input, as the queries place them.
        options.optimizer.join_reordering = false;
        if !broadcast {
            options.optimizer.hash_join_single_partition_threshold = 0;
            options.optimizer.hash_join_single_partition_threshold_rows = 0;
        }
        let rules = get_physical_optimizers(PhysicalOptimizerOptions {
            before_requirements: vec![Arc::new(DuplicateInsensitiveJoins)],
            ..Default::default()
        });
        let registry = StatisticsRegistry::with_providers(vec![
            Arc::new(ManyDuplicates),
            Arc::new(ConjunctStatisticsProvider),
            Arc::new(EquiJoinStatisticsProvider),
            Arc::new(ExpressionStatisticsProvider),
            Arc::new(GroupStatisticsProvider),
            Arc::new(InputStatisticsProvider),
        ]);
        let state = SessionStateBuilder::new()
            .with_config(SessionConfig::from(options).with_target_partitions(PARTITIONS))
            .with_default_features()
            .with_physical_optimizer_rules(rules)
            .with_optimizer_rules(
                Optimizer::new()
                    .rules
                    .into_iter()
                    .filter(|rule| rule.name() != "eliminate_join")
                    .collect(),
            )
            .with_statistics_registry(registry)
            .build();
        SessionContext::new_with_state(state)
    }

    /// A table of nullable Int64 columns, in [`PARTITIONS`] partitions.
    fn table(columns: &[&str], rows: &[Vec<Option<i64>>]) -> Arc<MemTable> {
        let schema = Arc::new(Schema::new(
            columns
                .iter()
                .map(|name| Field::new(*name, DataType::Int64, true))
                .collect::<Vec<_>>(),
        ));
        let partitions = (0..PARTITIONS)
            .map(|partition| {
                let part = rows
                    .iter()
                    .skip(partition)
                    .step_by(PARTITIONS)
                    .collect::<Vec<_>>();
                let arrays = (0..columns.len())
                    .map(|column| {
                        Arc::new(Int64Array::from(
                            part.iter().map(|row| row[column]).collect::<Vec<_>>(),
                        )) as _
                    })
                    .collect();
                vec![RecordBatch::try_new(Arc::clone(&schema), arrays).unwrap()]
            })
            .collect();
        Arc::new(MemTable::try_new(schema, partitions).unwrap())
    }

    /// Random rows of `columns` values below `range`, a tenth of them null.
    fn random_rows(
        rng: &mut StdRng,
        rows: usize,
        columns: usize,
        range: i64,
    ) -> Vec<Vec<Option<i64>>> {
        (0..rows)
            .map(|_| {
                (0..columns)
                    .map(|_| (rng.random_range(0..10) > 0).then(|| rng.random_range(0..range)))
                    .collect()
            })
            .collect()
    }

    /// Tables `f(k, v, w)`, `g(k, v, w)` and `d(k, x, lo)`, read in `session`.
    struct Tables {
        f: Arc<MemTable>,
        g: Arc<MemTable>,
        d: Arc<MemTable>,
    }

    impl Tables {
        fn random(rng: &mut StdRng) -> Self {
            Self {
                f: table(&["k", "v", "w"], &random_rows(rng, 300, 3, 20)),
                g: table(&["k", "v", "w"], &random_rows(rng, 200, 3, 20)),
                d: table(&["k", "x", "lo"], &random_rows(rng, 30, 3, 20)),
            }
        }

        fn read(&self, session: &SessionContext, name: &str) -> DataFrame {
            let table = match name {
                "f" => &self.f,
                "g" => &self.g,
                _ => &self.d,
            };
            session
                .read_table(Arc::clone(table) as _)
                .unwrap()
                .alias(name)
                .unwrap()
        }
    }

    /// The queries of the tests, over the tables of [`Tables`] read in a session.
    fn queries(tables: &Tables, session: &SessionContext) -> Vec<(&'static str, DataFrame)> {
        let f = || tables.read(session, "f");
        let g = || tables.read(session, "g");
        let d = || tables.read(session, "d");
        // `d` is the build side.
        let fd = || {
            d().join(f(), JoinType::Inner, &["d.k"], &["f.k"], None)
                .unwrap()
        };
        let fg = || {
            f().join(g(), JoinType::Inner, &["f.v"], &["g.v"], None)
                .unwrap()
        };
        let select = |frame: DataFrame, columns: &[&str]| {
            frame
                .select(columns.iter().map(|name| col(*name)).collect::<Vec<Expr>>())
                .unwrap()
        };
        vec![
            (
                "distinct of the build side",
                select(fd(), &["d.x"]).distinct().unwrap(),
            ),
            (
                "distinct of the probe side",
                select(fd(), &["f.v"]).distinct().unwrap(),
            ),
            (
                "distinct over two joins",
                select(
                    fd().join(g(), JoinType::Inner, &["f.v"], &["g.v"], None)
                        .unwrap(),
                    &["d.x", "d.lo"],
                )
                .distinct()
                .unwrap(),
            ),
            (
                "distinct over a join with a filter",
                select(
                    d().join(
                        f(),
                        JoinType::Inner,
                        &["d.k"],
                        &["f.k"],
                        Some(col("f.w").gt(col("d.lo"))),
                    )
                    .unwrap(),
                    &["d.x"],
                )
                .distinct()
                .unwrap(),
            ),
            (
                "minimum and maximum",
                fd().aggregate(vec![col("d.x")], vec![min(col("d.lo")), max(col("d.k"))])
                    .unwrap(),
            ),
            (
                "distinct of a random value",
                fd().select(vec![
                    col("d.x"),
                    datafusion::functions::math::expr_fn::random()
                        .lt(lit(0.5))
                        .alias("r"),
                ])
                .unwrap()
                .distinct()
                .unwrap(),
            ),
            (
                "a count, which counts duplicates",
                fd().aggregate(vec![col("d.x")], vec![count(lit(1))])
                    .unwrap(),
            ),
            (
                "a sum, which counts duplicates",
                fd().aggregate(vec![col("d.x")], vec![sum(col("d.lo"))])
                    .unwrap(),
            ),
            (
                "intersect",
                select(fd(), &["d.x"])
                    .intersect(select(
                        g().join(d(), JoinType::Inner, &["g.k"], &["d.k"], None)
                            .unwrap(),
                        &["d.x"],
                    ))
                    .unwrap(),
            ),
            (
                "except",
                select(fd(), &["d.x"])
                    .except(select(
                        g().join(d(), JoinType::Inner, &["g.v"], &["d.k"], None)
                            .unwrap(),
                        &["d.x"],
                    ))
                    .unwrap(),
            ),
            (
                "semi join over a join",
                d().join(
                    select(fg(), &["f.k"]),
                    JoinType::LeftSemi,
                    &["d.k"],
                    &["f.k"],
                    None,
                )
                .unwrap(),
            ),
            (
                "semi join with a filter",
                d().join(
                    select(fg(), &["f.k", "g.w"]),
                    JoinType::LeftSemi,
                    &["d.k"],
                    &["f.k"],
                    Some(col("g.w").gt(col("d.lo"))),
                )
                .unwrap(),
            ),
            (
                "semi join of distinct keys",
                d().join(
                    select(f(), &["f.k"]).distinct().unwrap(),
                    JoinType::LeftSemi,
                    &["d.k"],
                    &["f.k"],
                    None,
                )
                .unwrap(),
            ),
            (
                "anti join over a join",
                d().join(
                    select(fg(), &["f.k"]),
                    JoinType::LeftAnti,
                    &["d.k"],
                    &["f.k"],
                    None,
                )
                .unwrap(),
            ),
            (
                "distinct over a left join",
                select(
                    f().join(d(), JoinType::Left, &["f.k"], &["d.k"], None)
                        .unwrap(),
                    &["d.x"],
                )
                .distinct()
                .unwrap(),
            ),
            (
                "distinct over a limit",
                select(
                    f().sort(vec![
                        col("f.v").sort(true, true),
                        col("f.w").sort(true, true),
                    ])
                    .unwrap()
                    .limit(0, Some(7))
                    .unwrap()
                    .join(d(), JoinType::Inner, &["f.k"], &["d.k"], None)
                    .unwrap(),
                    &["d.x"],
                )
                .distinct()
                .unwrap(),
            ),
        ]
    }

    /// The physical plan of `frame` and its rows, sorted.
    async fn run(session: &SessionContext, frame: DataFrame) -> (String, Vec<String>) {
        let plan = frame.create_physical_plan().await.unwrap();
        let batches = collect(Arc::clone(&plan), session.task_ctx())
            .await
            .unwrap();
        let mut rows: Vec<String> = pretty_format_batches(&batches)
            .unwrap()
            .to_string()
            .lines()
            .filter(|line| line.starts_with('|'))
            .skip(1)
            .map(str::to_string)
            .collect();
        rows.sort();
        let plan = displayable(plan.as_ref()).indent(true).to_string();
        (plan, rows)
    }

    #[tokio::test]
    async fn inputs_that_ignore_duplicates_return_the_same_rows() {
        let mut rng = StdRng::seed_from_u64(7);
        for round in 0..4 {
            let tables = Tables::random(&mut rng);
            for broadcast in [false, true] {
                let off = session(false, broadcast);
                let on = session(true, broadcast);
                let expected = queries(&tables, &off);
                let actual = queries(&tables, &on);
                for ((name, expected), (_, actual)) in expected.into_iter().zip(actual) {
                    if name == "distinct of a random value" {
                        continue;
                    }
                    let (_, expected) = run(&off, expected).await;
                    let (plan, actual) = run(&on, actual).await;
                    assert_eq!(
                        actual, expected,
                        "round {round}, broadcast {broadcast}: {name}\n{plan}"
                    );
                }
            }
        }
    }

    /// The plan, as [`run`] returns it, of the query `name` of [`queries`].
    async fn plan_of(session: &SessionContext, tables: &Tables, name: &str) -> String {
        let (_, frame) = queries(tables, session)
            .into_iter()
            .find(|(query, _)| *query == name)
            .unwrap();
        run(session, frame).await.0
    }

    /// The join types of the hash joins of `plan`, in order.
    fn join_types(plan: &str) -> Vec<&str> {
        plan.lines()
            .filter_map(|line| line.split("join_type=").nth(1))
            .map(|rest| rest.split([',', ' ']).next().unwrap())
            .collect()
    }

    #[tokio::test]
    async fn an_inner_join_that_only_filters_becomes_a_semi_join() {
        let tables = Tables::random(&mut StdRng::seed_from_u64(1));
        let partitioned = session(true, false);
        let plan = plan_of(&partitioned, &tables, "distinct of the build side").await;
        assert_eq!(join_types(&plan), ["LeftSemi"], "{plan}");
        // The join with `g` only filters; the one below it returns columns of both inputs.
        let plan = plan_of(&partitioned, &tables, "distinct over two joins").await;
        assert_eq!(join_types(&plan), ["LeftSemi", "Inner"], "{plan}");
        // Aggregates that count duplicates keep the inner join.
        let plan = plan_of(&partitioned, &tables, "a sum, which counts duplicates").await;
        assert_eq!(join_types(&plan), ["Inner"], "{plan}");
        let plan = plan_of(&partitioned, &tables, "distinct over a left join").await;
        assert_eq!(join_types(&plan), ["Left"], "{plan}");
        // A random value is drawn once for each joined row.
        let plan = plan_of(&partitioned, &tables, "distinct of a random value").await;
        assert_eq!(join_types(&plan), ["Inner"], "{plan}");
    }

    #[tokio::test]
    async fn a_broadcast_join_keeps_its_build_side_and_deduplicates_its_probe_side() {
        let tables = Tables::random(&mut StdRng::seed_from_u64(2));
        let broadcast = session(true, true);
        // `d` is the build side: a semi join returning it would be partitioned on a cluster. It
        // stays an inner join, over the distinct keys of `f` in each partition.
        let plan = plan_of(&broadcast, &tables, "distinct of the build side").await;
        assert!(plan.contains("mode=CollectLeft"), "{plan}");
        assert_eq!(join_types(&plan), ["Inner"], "{plan}");
        let join = plan
            .lines()
            .position(|line| line.contains("HashJoinExec"))
            .unwrap();
        assert!(
            plan.lines()
                .skip(join)
                .any(|line| line.contains("AggregateExec: mode=Partial, gby=[k@0 as k]")),
            "{plan}"
        );
        // `f` is the probe side, which a semi join returns as it streams.
        let plan = plan_of(&broadcast, &tables, "distinct of the probe side").await;
        assert_eq!(join_types(&plan), ["RightSemi"], "{plan}");
    }

    #[tokio::test]
    async fn a_filtering_side_is_made_distinct_before_the_join() {
        let tables = Tables::random(&mut StdRng::seed_from_u64(3));
        let partitioned = session(true, false);
        let plan = plan_of(&partitioned, &tables, "semi join over a join").await;
        let join = plan
            .lines()
            .position(|line| line.contains("HashJoinExec"))
            .unwrap();
        let below = plan.lines().skip(join).collect::<Vec<_>>().join("\n");
        assert!(
            below.contains("AggregateExec: mode=FinalPartitioned, gby=[__distinct_key_0@0")
                && below.contains("AggregateExec: mode=Partial, gby=[k@0 as __distinct_key_0]"),
            "{plan}"
        );
        // A filter that reads other columns of the side than its keys would need them among
        // the final aggregation's groups, which then would not partition the side as the join
        // does.
        let plan = plan_of(&partitioned, &tables, "semi join with a filter").await;
        assert!(!plan.contains("__distinct_key"), "{plan}");
        // The rows of an aggregation by the keys are distinct already.
        let plan = plan_of(&partitioned, &tables, "semi join of distinct keys").await;
        assert!(!plan.contains("__distinct_key"), "{plan}");
    }

    #[tokio::test]
    async fn the_rule_can_be_turned_off() {
        let tables = Tables::random(&mut StdRng::seed_from_u64(4));
        let off = session(false, false);
        let plan = plan_of(&off, &tables, "distinct of the build side").await;
        assert_eq!(join_types(&plan), ["Inner"], "{plan}");
    }
}
