//! Counts of many distinct values beside other aggregates, each computed apart from them:
//!
//! ```sql
//! SELECT g, SUM(x), AVG(y), COUNT(DISTINCT v) FROM t GROUP BY g
//! -- becomes
//! SELECT g, MAX(a), MAX(b), COALESCE(MAX(c), 0) FROM (
//!   SELECT g, SUM(x) AS a, AVG(y) AS b, NULL AS c FROM t GROUP BY g
//!   UNION ALL
//!   SELECT g, NULL, NULL, COUNT(DISTINCT v) FROM t GROUP BY g
//! ) GROUP BY g
//! ```
//!
//! With accumulators, one partition merges all the distinct values of a group on one core. Finding
//! the distinct (group, value) pairs first spreads the values over all cores, but then every pair
//! carries the states of the other aggregates, which costs more than it saves where the pairs are
//! many, and is not possible for several counts of different values. Computed apart, the pairs of
//! each count carry nothing, and the other aggregates have only a state for each group. Each part
//! has a row for each group, since all read the same rows, so the last aggregation passes on the
//! one value there is of each column.
//!
//! The parts read the grouping columns and those of the filters again. The rewrite is therefore
//! for a scan of one Iceberg table whose statistics tell that the merging dominates, and whose
//! filters are cheap to evaluate again (see [`separate_counts`]).

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Schema};
use datafusion::common::config::ConfigOptions;
use datafusion::common::{Column, Result, ScalarValue};
use datafusion::functions::expr_fn::coalesce;
use datafusion::functions_aggregate::count::Count;
use datafusion::functions_aggregate::expr_fn::max;
use datafusion::logical_expr::expr::AggregateFunction;
use datafusion::logical_expr::{Aggregate, Expr, LogicalPlan, Projection, TableScan, Union, lit};
use lakeserve_common_datafusion::options::PlanResources;
use lakeserve_common_datafusion::session::topology::Deployment;
use lakeserve_execution::optimizer::eager_aggregation::estimated_rows;
use lakeserve_iceberg::logical::IcebergTableSource;

use super::grouped_distinct;

/// Fewer rows than this are not worth reading some of their columns again: a million broke even. A
/// cost threshold.
const MIN_ROWS: u64 = 1 << 21;
/// The fewest cores of a cluster that computes one grouped count apart. Its workers send each
/// other the pairs, which took six cores longer than merging the values of the largest group took
/// one. A cost threshold.
const MIN_CLUSTER_CORES: usize = 16;
/// The most counts computed apart, each of which reads the grouping columns again. A cost
/// threshold.
const MAX_COUNTS: usize = 4;

fn function(mut expr: &Expr) -> Option<&AggregateFunction> {
    while let Expr::Alias(alias) = expr {
        expr = &alias.expr;
    }
    match expr {
        Expr::AggregateFunction(function) => Some(function),
        _ => None,
    }
}

fn is_count(expr: &Expr) -> bool {
    function(expr).is_some_and(|function| function.func.inner().is::<Count>())
}

/// `COUNT(*)`: the state that a pair carries is the length of its run of rows, which costs the
/// pairs little.
fn counts_rows(expr: &Expr) -> bool {
    is_count(expr)
        && function(expr).is_some_and(|function| {
            let params = &function.params;
            !params.distinct
                && params.filter.is_none()
                && matches!(params.args.as_slice(), [Expr::Literal(value, _)] if !value.is_null())
        })
}

/// Whether evaluating an expression again gives the same values.
fn is_repeatable(expr: &Expr) -> bool {
    let reads_plan = expr.exists(|expr| {
        Ok(matches!(
            expr,
            Expr::ScalarSubquery(_)
                | Expr::Exists(_)
                | Expr::InSubquery(_)
                | Expr::SetComparison(_)
                | Expr::OuterReferenceColumn(..)
        ))
    });
    !expr.is_volatile() && reads_plan.is_ok_and(|reads_plan| !reads_plan)
}

/// Whether an expression reads columns of fixed width alone, which are small and fast to decode.
fn is_narrow(expr: &Expr, data_type: impl Fn(&Column) -> Option<DataType>) -> bool {
    expr.column_refs().into_iter().all(|column| {
        data_type(column).is_some_and(|data_type| data_type.primitive_width().is_some())
    })
}

/// The scan of `plan` if it reads the rows of one table, each once, and reading a few of its columns
/// again gives the same rows without repeating expensive work: no filter reads strings, which can
/// cost more than all the aggregation.
fn scan_cheap_to_repeat(mut plan: &LogicalPlan) -> Option<&TableScan> {
    let mut filtered = false;
    loop {
        plan = match plan {
            LogicalPlan::Projection(projection) => {
                let cheap = |expr: &Expr| match filtered {
                    // The filter above may read any of these.
                    true => matches!(grouped_distinct::unaliased(expr), Expr::Column(_)),
                    false => is_repeatable(expr),
                };
                if !projection.expr.iter().all(cheap) {
                    return None;
                }
                &projection.input
            }
            LogicalPlan::SubqueryAlias(alias) => &alias.input,
            LogicalPlan::Filter(filter) => {
                filtered = true;
                let schema = filter.input.schema();
                let data_type = |column: &Column| {
                    let field = schema.field_from_column(column).ok()?;
                    Some(field.data_type().clone())
                };
                if !is_repeatable(&filter.predicate) || !is_narrow(&filter.predicate, data_type) {
                    return None;
                }
                &filter.input
            }
            LogicalPlan::TableScan(scan) => {
                let schema: Arc<Schema> = scan.source.schema();
                let data_type = |column: &Column| {
                    let field = schema.field_with_name(&column.name).ok()?;
                    Some(field.data_type().clone())
                };
                let cheap = |filter: &Expr| is_repeatable(filter) && is_narrow(filter, data_type);
                return (scan.fetch.is_none() && scan.filters.iter().all(cheap)).then_some(scan);
            }
            _ => return None,
        }
    }
}

/// Whether the last aggregation passes on the one value of an aggregate in a group unchanged:
/// `MAX` of it and NULLs is the value, or NULL where it is NULL. A count is never NULL, which
/// [`separate`] restores.
fn passes_through(expr: &Expr, data_type: &DataType, nullable: bool) -> bool {
    let has_maximum = match data_type {
        DataType::Interval(_) => false,
        DataType::Boolean
        | DataType::Utf8
        | DataType::LargeUtf8
        | DataType::Utf8View
        | DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView => true,
        other => other.is_primitive(),
    };
    has_maximum && (nullable || is_count(expr))
}

/// The positions, among the aggregates of `aggregate`, of the counts of distinct values that are
/// faster computed apart from the rest. There are none where the accumulators have little to
/// merge, where the rows cannot be read again cheaply, or where one count has nothing beside it
/// but the number of rows: finding the pairs first then does as well in one pass.
pub(super) fn separate_counts(
    aggregate: &Aggregate,
    deployment: Deployment,
    options: &ConfigOptions,
) -> Vec<usize> {
    let input = &aggregate.input;
    if aggregate.aggr_expr.len() < 2
        || !aggregate
            .aggr_expr
            .iter()
            .any(|expr| function(expr).is_some_and(|function| function.params.distinct))
        || aggregate
            .group_expr
            .iter()
            .any(|expr| matches!(expr, Expr::GroupingSet(_)))
    {
        return vec![];
    }
    // The values and the groups are evaluated in more than one part.
    let is_cheap = |expr: &Expr| {
        let expr = grouped_distinct::unaliased(expr);
        let data_type = |column: &Column| {
            let field = input.schema().field_from_column(column).ok()?;
            Some(field.data_type().clone())
        };
        is_repeatable(expr) && (matches!(expr, Expr::Column(_)) || is_narrow(expr, data_type))
    };
    // Of other tables, the files may change between two scans.
    let is_snapshot = scan_cheap_to_repeat(input)
        .is_some_and(|scan| scan.source.downcast_ref::<IcebergTableSource>().is_some());
    if !is_snapshot || !aggregate.group_expr.iter().all(is_cheap) {
        return vec![];
    }
    let Some(rows) = estimated_rows(input).filter(|rows| *rows >= MIN_ROWS) else {
        return vec![];
    };
    let groups = aggregate.group_expr.len();
    let all_pass_through = aggregate.aggr_expr.iter().enumerate().all(|(i, expr)| {
        let field = aggregate.schema.field(groups + i);
        passes_through(expr, field.data_type(), field.is_nullable())
    });
    if !all_pass_through {
        return vec![];
    }
    let mut counts = vec![];
    for (position, expr) in aggregate.aggr_expr.iter().enumerate() {
        let Ok(alone) = Aggregate::try_new(
            Arc::clone(input),
            aggregate.group_expr.clone(),
            vec![expr.clone()],
        ) else {
            return vec![];
        };
        let Some(value) = grouped_distinct::lone_count(&alone) else {
            continue;
        };
        // Those of strings have a rule of their own, which also bounds their memory.
        if grouped_distinct::counts_distinct_bytes(&alone) || !is_cheap(value) {
            continue;
        }
        let few_groups = groups == 0 || grouped_distinct::has_few_groups(&alone);
        if few_groups
            && grouped_distinct::merges_dominate_among(&alone, rows as usize, options)
                .unwrap_or(false)
            // The pairs of all the counts are in memory together.
            && grouped_distinct::pairs_fit(&alone, counts.len() + 1, options)
        {
            counts.push(position);
        }
        if counts.len() == MAX_COUNTS {
            break;
        }
    }
    let only_rows_beside = aggregate
        .aggr_expr
        .iter()
        .enumerate()
        .all(|(i, expr)| counts.contains(&i) || counts_rows(expr));
    let spreads = spreads_enough(
        deployment,
        groups > 0,
        counts.len(),
        PlanResources::local_cores(options),
    );
    if !spreads || counts.len() == 1 && only_rows_beside {
        return vec![];
    }
    counts
}

/// Whether there are cores enough to find the pairs of `counts` counts. Without groups, all the
/// values would meet on one core, and the values of several counts take their accumulators as many
/// times longer to merge.
fn spreads_enough(deployment: Deployment, grouped: bool, counts: usize, cores: usize) -> bool {
    deployment == Deployment::SingleProcess || !grouped || counts > 1 || cores >= MIN_CLUSTER_CORES
}

/// Computes the aggregates at `counts` apart from the others, and from each other.
pub(super) fn separate(aggregate: &Aggregate, counts: &[usize]) -> Result<LogicalPlan> {
    let groups = aggregate.group_expr.len();
    let all = aggregate.aggr_expr.len();
    let mut parts: Vec<Vec<usize>> = counts.iter().map(|count| vec![*count]).collect();
    let rest: Vec<usize> = (0..all).filter(|i| !counts.contains(i)).collect();
    if rest.iter().all(|i| counts_rows(&aggregate.aggr_expr[*i])) {
        // The pairs of a count give the number of rows without another pass.
        parts[0].extend(rest);
    } else {
        parts.push(rest);
    }

    let group_name = |i: usize| format!("__separate_group_{i}");
    let value_name = |i: usize| format!("__separate_value_{i}");
    let mut inputs = Vec::with_capacity(parts.len());
    for part in parts {
        let aggregates = part.iter().map(|i| aggregate.aggr_expr[*i].clone());
        let part_aggregate = Aggregate::try_new(
            Arc::clone(&aggregate.input),
            aggregate.group_expr.clone(),
            aggregates.collect(),
        )?;
        let schema = Arc::clone(&part_aggregate.schema);
        let output = |i: usize| Expr::Column(Column::from(schema.qualified_field(i)));
        let mut exprs = Vec::with_capacity(groups + all);
        exprs.extend((0..groups).map(|i| output(i).alias(group_name(i))));
        for i in 0..all {
            let value = match part.iter().position(|computed| *computed == i) {
                Some(position) => output(groups + position),
                None => {
                    let data_type = aggregate.schema.field(groups + i).data_type();
                    lit(ScalarValue::try_from(data_type)?)
                }
            };
            exprs.push(value.alias(value_name(i)));
        }
        let part_aggregate = Arc::new(LogicalPlan::Aggregate(part_aggregate));
        let projection = Projection::try_new(exprs, part_aggregate)?;
        inputs.push(Arc::new(LogicalPlan::Projection(projection)));
    }

    let column = |name: String| Expr::Column(Column::from_name(name));
    let combined = Aggregate::try_new(
        Arc::new(LogicalPlan::Union(Union::try_new(inputs)?)),
        (0..groups).map(|i| column(group_name(i))).collect(),
        (0..all)
            .map(|i| max(column(value_name(i))).alias(value_name(i)))
            .collect(),
    )?;
    let mut exprs = Vec::with_capacity(groups + all);
    for (i, (qualifier, field)) in aggregate.schema.iter().enumerate() {
        let value = match i.checked_sub(groups) {
            None => column(group_name(i)),
            Some(i) if is_count(&aggregate.aggr_expr[i]) => {
                coalesce(vec![column(value_name(i)), lit(0i64)])
            }
            Some(i) => column(value_name(i)),
        };
        exprs.push(value.alias_qualified(qualifier.cloned(), field.name()));
    }
    Ok(LogicalPlan::Projection(Projection::try_new(
        exprs,
        Arc::new(LogicalPlan::Aggregate(combined)),
    )?))
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{Int32Array, Int64Array, RecordBatch, StringArray};
    use datafusion::arrow::util::pretty::pretty_format_batches;
    use datafusion::common::tree_node::{Transformed, TreeNode};
    use datafusion::prelude::{SessionConfig, SessionContext};

    use super::*;

    fn session(rows: bool) -> Result<SessionContext> {
        let groups = vec![Some(1), Some(1), None, Some(2), None, Some(1), Some(3)];
        let values = vec![Some(7), Some(7), Some(7), None, Some(8), Some(9), Some(0)];
        let others = vec![Some(1), Some(2), Some(1), Some(1), None, None, Some(5)];
        let texts = vec![Some("b"), Some("a"), None, None, Some(""), Some("c"), None];
        let batch = RecordBatch::try_from_iter([
            ("g", Arc::new(Int32Array::from(groups)) as _),
            ("v", Arc::new(Int64Array::from(values)) as _),
            ("w", Arc::new(Int64Array::from(others)) as _),
            ("s", Arc::new(StringArray::from(texts)) as _),
        ])?;
        let config = SessionConfig::new().with_target_partitions(3);
        let context = SessionContext::new_with_config(config);
        context.register_batch("t", batch.slice(0, if rows { batch.num_rows() } else { 0 }))?;
        Ok(context)
    }

    /// The answers of the statement as it is, and with the counts at `counts` computed apart.
    async fn answers(sql: &str, counts: &[usize], rows: bool) -> Result<(String, String)> {
        let context = session(rows)?;
        let plan = context.state().create_logical_plan(sql).await?;
        let separated = plan.clone().transform_down(|plan| match &plan {
            LogicalPlan::Aggregate(aggregate) if aggregate.aggr_expr.len() > counts.len() => {
                let separated = separate(aggregate, counts)?;
                assert!(
                    aggregate
                        .schema
                        .logically_equivalent_names_and_types(separated.schema()),
                    "{} {}",
                    aggregate.schema,
                    separated.schema()
                );
                Ok(Transformed::new(
                    separated,
                    true,
                    datafusion::common::tree_node::TreeNodeRecursion::Stop,
                ))
            }
            _ => Ok(Transformed::no(plan)),
        })?;
        assert!(separated.transformed);
        let mut answers = vec![];
        for plan in [plan, separated.data] {
            let batches = context.execute_logical_plan(plan).await?.collect().await?;
            answers.push(pretty_format_batches(&batches)?.to_string());
        }
        let separated = answers.pop().unwrap_or_default();
        Ok((answers.pop().unwrap_or_default(), separated))
    }

    #[tokio::test]
    async fn counts_apart_from_the_other_aggregates_give_the_same_rows() -> Result<()> {
        for (sql, counts) in [
            (
                "SELECT g, sum(w), count(*) AS c, avg(w), count(DISTINCT v), min(s), max(s), \
                 count(w), stddev(w), bool_or(w > 1) FROM t GROUP BY g ORDER BY g",
                vec![3],
            ),
            // The position of the counts and several of them, over an expression of the groups.
            (
                "SELECT g % 2 AS odd, count(DISTINCT v), count(DISTINCT w), sum(w) \
                 FROM t GROUP BY g % 2 ORDER BY odd",
                vec![0, 1],
            ),
            // The number of rows is found with the first count.
            (
                "SELECT g, count(DISTINCT v), count(*), count(DISTINCT w) \
                 FROM t WHERE w IS NOT NULL GROUP BY g ORDER BY g",
                vec![0, 2],
            ),
            // A filter keeps its own aggregate's rows, and groups without any.
            (
                "SELECT g, w, sum(v) FILTER (WHERE v > 7), count(v) FILTER (WHERE v > 7), \
                 count(DISTINCT v) FROM t GROUP BY g, w ORDER BY g, w",
                vec![2],
            ),
            (
                "SELECT avg(v), count(DISTINCT w), sum(w), count(DISTINCT v) FROM t",
                vec![1, 3],
            ),
        ] {
            for rows in [true, false] {
                let (expected, separated) = answers(sql, &counts, rows).await?;
                assert_eq!(expected, separated, "{sql}");
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn only_rows_that_are_cheap_to_read_again_are() -> Result<()> {
        let context = session(true)?;
        for (sql, cheap) in [
            ("SELECT g, s, v + 1 FROM t", true),
            ("SELECT g FROM t WHERE v > 7 AND w IS NOT NULL", true),
            ("SELECT g FROM (SELECT g, v FROM t) q WHERE v > 7", true),
            ("SELECT g FROM t WHERE s LIKE '%a%'", false),
            ("SELECT g FROM t WHERE random() < 0.5", false),
            ("SELECT g, random() FROM t", false),
            ("SELECT g FROM t WHERE v > (SELECT max(w) FROM t)", false),
            (
                "SELECT g FROM (SELECT g, length(s) AS n FROM t) q WHERE n > 1",
                false,
            ),
            ("SELECT g FROM t LIMIT 3", false),
            ("SELECT g FROM t JOIN (SELECT 7 AS v) q USING (v)", false),
            ("SELECT DISTINCT g FROM t", false),
        ] {
            let plan = context.state().create_logical_plan(sql).await?;
            assert_eq!(scan_cheap_to_repeat(&plan).is_some(), cheap, "{sql}");
        }
        Ok(())
    }

    #[test]
    fn values_pass_through_the_last_aggregation_unless_their_type_has_no_maximum() {
        use datafusion::functions_aggregate::expr_fn::{count_distinct, sum};
        use datafusion::logical_expr::col;

        let value = sum(col("w"));
        assert!(passes_through(&value, &DataType::Decimal128(38, 2), true));
        assert!(passes_through(&value, &DataType::Utf8View, true));
        assert!(!passes_through(&value, &DataType::Int64, false));
        let list = DataType::new_list(DataType::Int64, true);
        assert!(!passes_through(&value, &list, true));
        let count = count_distinct(col("w")).alias("c");
        assert!(passes_through(&count, &DataType::Int64, false));
    }

    #[test]
    fn a_small_cluster_does_not_exchange_the_pairs_of_one_grouped_count() {
        use Deployment::{Mesh, SingleProcess};

        assert!(spreads_enough(SingleProcess, true, 1, 2));
        assert!(!spreads_enough(Mesh, true, 1, 6));
        assert!(spreads_enough(Mesh, true, 1, 64));
        assert!(spreads_enough(Mesh, true, 2, 6));
        assert!(spreads_enough(Mesh, false, 1, 6));
    }
}
