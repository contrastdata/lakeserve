//! Subquery elimination by window aggregation (WinMagic; Zuzarte et al., "WinMagic: Subquery
//! Elimination Using Window Aggregation", SIGMOD 2003):
//!
//! ```sql
//! SELECT SUM(s.price) FROM sales s JOIN product p ON p.id = s.product_id
//! WHERE p.brand = 'a'
//!   AND s.qty < (SELECT 0.2 * AVG(s2.qty) FROM sales s2 WHERE s2.product_id = p.id)
//! ```
//!
//! evaluates `AVG(s.qty) OVER (PARTITION BY s.product_id)` over the outer rows instead of the
//! correlated subquery. The subquery's relation must be a scan equal to one the outer joins
//! read, correlated by equalities to columns the outer query binds to that relation's keys,
//! and the other outer predicates may touch that relation only through those keys. Then the
//! rows of a key reach the window all equally often or not at all, and `AVG`, `MIN` and `MAX`
//! (the only aggregates allowed) do not change when all rows repeat equally. A key that is
//! null gives the subquery no rows, so its value is null there too. The predicates must not be
//! volatile.
//!
//! `shared_groups` covers the uncorrelated case: a `HAVING` that compares a group's counts with
//! their `AVG` over the same grouping becomes an unpartitioned window over the groups. There is
//! no cost gate: the rewrite removes the second scan and aggregation.

mod shared_groups;

use std::any::Any;
use std::collections::HashSet;
use std::sync::Arc;

use datafusion::datasource::DefaultTableSource;
use datafusion::functions_aggregate::average::Avg;
use datafusion::functions_aggregate::min_max::{Max, Min};
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{Column, NullEquality, Result, ScalarValue, internal_datafusion_err};
use datafusion_expr::expr::{AggregateFunction, WindowFunction, WindowFunctionParams};
use datafusion_expr::utils::{
    conjunction, disjunction, split_conjunction, split_conjunction_owned,
};
use datafusion_expr::{
    BinaryExpr, Expr, ExprSchemable, JoinType, LogicalPlan, LogicalPlanBuilder, Operator, Subquery,
    TableScan, WindowFrame, WindowFunctionDefinition, when,
};
use lakeserve_function::aggregate::avg::SparkAvg;

/// The rewrite described in the module documentation.
#[derive(Debug)]
pub struct ScalarSubqueryToWindow;

impl OptimizerRule for ScalarSubqueryToWindow {
    fn name(&self) -> &str {
        "scalar_subquery_to_window"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        let LogicalPlan::Filter(filter) = &plan else {
            return Ok(Transformed::no(plan));
        };
        let (after, before): (Vec<Expr>, Vec<Expr>) =
            split_conjunction_owned(filter.predicate.clone())
                .into_iter()
                .partition(has_subquery);
        if before.iter().any(Expr::is_volatile) {
            return Ok(Transformed::no(plan));
        }
        let mut found = None;
        for expr in &after {
            expr.apply(|expr| {
                if let Expr::ScalarSubquery(query) = expr
                    && let Some(candidate) = candidate(query, &filter.input, &before)?
                {
                    found = Some((expr.clone(), candidate));
                    return Ok(TreeNodeRecursion::Stop);
                }
                Ok(TreeNodeRecursion::Continue)
            })?;
            if found.is_some() {
                break;
            }
        }
        let Some((subquery, candidate)) = found else {
            return Ok(Transformed::no(plan));
        };
        let names = candidate
            .windows
            .iter()
            .map(|_| config.alias_generator().next("__lakeserve_window"))
            .collect::<Vec<_>>();
        let input = LogicalPlanBuilder::from(Arc::clone(&filter.input));
        let input = match conjunction(before) {
            Some(predicate) => input.filter(predicate)?,
            None => input,
        };
        let window = input
            .window(
                candidate
                    .windows
                    .into_iter()
                    .zip(&names)
                    .map(|(window, name)| window.alias(name)),
            )?
            .build()?;
        for ((_, data_type), name) in candidate.outputs.iter().zip(&names) {
            if window
                .schema()
                .field_with_unqualified_name(name)?
                .data_type()
                != data_type
            {
                return Ok(Transformed::no(plan));
            }
        }
        let mut value = candidate
            .value
            .transform(|expr| {
                let Expr::Column(column) = &expr else {
                    return Ok(Transformed::no(expr));
                };
                match candidate
                    .outputs
                    .iter()
                    .position(|(output, _)| output == column)
                {
                    Some(index) => Ok(Transformed::yes(Expr::Column(Column::from_name(
                        &names[index],
                    )))),
                    None => Ok(Transformed::no(expr)),
                }
            })?
            .data;
        if let Some(unbound) = disjunction(
            candidate
                .unbound
                .into_iter()
                .map(|key| Expr::Column(key).is_null()),
        ) {
            let null = ScalarValue::try_from(value.get_type(window.schema())?)?;
            value = when(unbound, Expr::Literal(null, None)).otherwise(value)?;
        }
        let predicate = conjunction(
            after
                .into_iter()
                .map(|expr| {
                    expr.transform(|expr| {
                        if expr == subquery {
                            Ok(Transformed::yes(value.clone()))
                        } else {
                            Ok(Transformed::no(expr))
                        }
                    })
                    .map(|result| result.data)
                })
                .collect::<Result<Vec<_>>>()?,
        )
        .ok_or_else(|| internal_datafusion_err!("missing scalar subquery predicate"))?;
        let plan = LogicalPlanBuilder::from(window)
            .filter(predicate)?
            .project(
                filter
                    .input
                    .schema()
                    .columns()
                    .into_iter()
                    .map(Expr::Column),
            )?
            .build()?;
        Ok(Transformed::yes(plan))
    }
}

struct Candidate {
    windows: Vec<Expr>,
    outputs: Vec<(Column, arrow::datatypes::DataType)>,
    value: Expr,
    unbound: Vec<Column>,
}

/// The window aggregates over a relation of the outer join tree that equals the
/// subquery's input, or none when the rewrite cannot preserve the subquery's values.
fn candidate(query: &Subquery, input: &LogicalPlan, before: &[Expr]) -> Result<Option<Candidate>> {
    let (projection, aggregate) = match query.subquery.as_ref() {
        LogicalPlan::Projection(projection) => (Some(projection), projection.input.as_ref()),
        plan => (None, plan),
    };
    let LogicalPlan::Aggregate(aggregate) = aggregate else {
        return Ok(None);
    };
    if let LogicalPlan::Aggregate(outer) = input
        && before.is_empty()
        && query.outer_ref_columns.is_empty()
    {
        return shared_groups::candidate(projection, aggregate, outer);
    }
    let LogicalPlan::Filter(correlation) = aggregate.input.as_ref() else {
        return Ok(None);
    };
    let relation = correlation.input.as_ref();
    if !aggregate.group_expr.is_empty()
        || relation.exists(|node| {
            Ok(node.contains_outer_reference() || node.expressions().iter().any(Expr::is_volatile))
        })?
    {
        return Ok(None);
    }
    let outputs = aggregate
        .schema
        .columns()
        .into_iter()
        .zip(aggregate.schema.fields().iter())
        .map(|(column, field)| (column, field.data_type().clone()))
        .collect::<Vec<_>>();
    let value = match projection {
        Some(projection) => {
            let [expr] = projection.expr.as_slice() else {
                return Ok(None);
            };
            expr.clone().unalias()
        }
        None => {
            let [(column, _)] = outputs.as_slice() else {
                return Ok(None);
            };
            Expr::Column(column.clone())
        }
    };
    if value.contains_outer() || has_subquery(&value) {
        return Ok(None);
    }
    let mut pairs = Vec::new();
    for expr in split_conjunction(&correlation.predicate) {
        let Expr::BinaryExpr(BinaryExpr {
            left,
            op: Operator::Eq,
            right,
        }) = expr
        else {
            return Ok(None);
        };
        match (left.as_ref(), right.as_ref()) {
            (Expr::Column(inner), Expr::OuterReferenceColumn(_, outer))
            | (Expr::OuterReferenceColumn(_, outer), Expr::Column(inner)) => {
                if !input.schema().has_column(outer) {
                    return Ok(None);
                }
                pairs.push((inner, outer));
            }
            _ => return Ok(None),
        }
    }
    let mut functions = Vec::new();
    for expr in &aggregate.aggr_expr {
        let Expr::AggregateFunction(function) = unalias(expr) else {
            return Ok(None);
        };
        let AggregateFunction { func, params } = function;
        let kind = func.inner().as_ref() as &dyn Any;
        if params.distinct
            || params.filter.is_some()
            || !params.order_by.is_empty()
            || params
                .args
                .iter()
                .any(|arg| arg.contains_outer() || has_subquery(arg))
            || !(kind.is::<SparkAvg>() || kind.is::<Avg>() || kind.is::<Min>() || kind.is::<Max>())
        {
            return Ok(None);
        }
        functions.push(function);
    }
    let Some((scan, indices)) = base_relation(relation) else {
        return Ok(None);
    };
    let mut leaves = Vec::new();
    let mut conditions = before.to_vec();
    let mut bindings = before
        .iter()
        .filter_map(|expr| match expr {
            Expr::BinaryExpr(BinaryExpr {
                left,
                op: Operator::Eq,
                right,
            }) => match (left.as_ref(), right.as_ref()) {
                (Expr::Column(left), Expr::Column(right)) => Some((left.clone(), right.clone())),
                _ => None,
            },
            _ => None,
        })
        .collect::<Vec<_>>();
    join_tree(input, &mut leaves, &mut conditions, &mut bindings);
    'leaves: for leaf in leaves {
        let Some((leaf_scan, leaf_indices)) = base_relation(leaf) else {
            continue;
        };
        if !same_scan(leaf_scan, scan) {
            continue;
        }
        let leaf_columns = leaf.schema().columns();
        let map = |column: &Column| {
            let index = relation.schema().index_of_column(column).ok()?;
            let position = leaf_indices
                .iter()
                .position(|base| *base == indices[index])?;
            leaf_columns.get(position).cloned()
        };
        let mut keys = Vec::new();
        let mut unbound = Vec::new();
        for (inner, outer) in &pairs {
            let Some(key) = map(inner) else {
                continue 'leaves;
            };
            if &key == *outer {
                unbound.push(key.clone());
            } else if !bindings.iter().any(|(left, right)| {
                (left == &key && right == *outer) || (right == &key && left == *outer)
            }) {
                continue 'leaves;
            }
            keys.push(key);
        }
        let leaf_columns = leaf_columns.iter().collect::<HashSet<_>>();
        if conditions.iter().any(|condition| {
            condition
                .column_refs()
                .into_iter()
                .any(|column| leaf_columns.contains(column) && !keys.contains(column))
        }) {
            continue;
        }
        let mut windows = Vec::new();
        for function in &functions {
            if function.params.args.iter().any(|arg| {
                arg.column_refs()
                    .into_iter()
                    .any(|column| map(column).is_none())
            }) {
                continue 'leaves;
            }
            let args = function
                .params
                .args
                .iter()
                .map(|arg| {
                    arg.clone()
                        .transform(|expr| match &expr {
                            Expr::Column(column) => map(column)
                                .map(|column| Transformed::yes(Expr::Column(column)))
                                .ok_or_else(|| internal_datafusion_err!("unmapped column")),
                            _ => Ok(Transformed::no(expr)),
                        })
                        .map(|result| result.data)
                })
                .collect::<Result<Vec<_>>>()?;
            windows.push(Expr::from(WindowFunction {
                fun: WindowFunctionDefinition::AggregateUDF(Arc::clone(&function.func)),
                params: WindowFunctionParams {
                    args,
                    partition_by: keys.iter().cloned().map(Expr::Column).collect(),
                    order_by: vec![],
                    window_frame: WindowFrame::new(None),
                    filter: None,
                    null_treatment: function.params.null_treatment,
                    distinct: false,
                },
            }));
        }
        return Ok(Some(Candidate {
            windows,
            outputs,
            value,
            unbound,
        }));
    }
    Ok(None)
}

/// Collects the relations joined by a tree of inner joins, with the join conditions
/// and the column equalities that reject nulls.
fn join_tree<'a>(
    plan: &'a LogicalPlan,
    leaves: &mut Vec<&'a LogicalPlan>,
    conditions: &mut Vec<Expr>,
    bindings: &mut Vec<(Column, Column)>,
) {
    let LogicalPlan::Join(join) = plan else {
        leaves.push(plan);
        return;
    };
    if join.join_type != JoinType::Inner {
        leaves.push(plan);
        return;
    }
    for (left, right) in &join.on {
        conditions.push(left.clone().eq(right.clone()));
        if join.null_equality == NullEquality::NullEqualsNothing
            && let (Expr::Column(left), Expr::Column(right)) = (left, right)
        {
            bindings.push((left.clone(), right.clone()));
        }
    }
    conditions.extend(join.filter.clone());
    join_tree(&join.left, leaves, conditions, bindings);
    join_tree(&join.right, leaves, conditions, bindings);
}

/// The table scan below aliases and column-only projections, with the scan column
/// that each output column reads.
pub(super) fn base_relation(plan: &LogicalPlan) -> Option<(&TableScan, Vec<usize>)> {
    let (LogicalPlan::TableScan(scan), indices) = column_projection(plan)? else {
        return None;
    };
    Some((scan, indices))
}

/// The input beneath column projections and the input position of each output column.
pub(super) fn column_projection(plan: &LogicalPlan) -> Option<(&LogicalPlan, Vec<usize>)> {
    match plan {
        LogicalPlan::SubqueryAlias(alias) => column_projection(&alias.input),
        LogicalPlan::Projection(projection) => {
            let (scan, indices) = column_projection(&projection.input)?;
            let columns = projection
                .expr
                .iter()
                .map(|expr| {
                    let mut expr = expr;
                    while let Expr::Alias(alias) = expr {
                        expr = &alias.expr;
                    }
                    let Expr::Column(column) = expr else {
                        return None;
                    };
                    let index = projection.input.schema().index_of_column(column).ok()?;
                    indices.get(index).copied()
                })
                .collect::<Option<Vec<_>>>()?;
            Some((scan, columns))
        }
        _ => Some((plan, (0..plan.schema().fields().len()).collect())),
    }
}

/// Whether two scans read the same rows of the same table source.
pub(super) fn same_scan(left: &TableScan, right: &TableScan) -> bool {
    left == right && same_source(left, right)
}

pub(super) fn same_source(left: &TableScan, right: &TableScan) -> bool {
    if Arc::ptr_eq(&left.source, &right.source) {
        return true;
    }
    match (
        left.source.as_ref().downcast_ref::<DefaultTableSource>(),
        right.source.as_ref().downcast_ref::<DefaultTableSource>(),
    ) {
        (Some(left), Some(right)) => Arc::ptr_eq(&left.table_provider, &right.table_provider),
        _ => false,
    }
}

fn unalias(expr: &Expr) -> &Expr {
    match expr {
        Expr::Alias(alias) => alias.expr.as_ref(),
        _ => expr,
    }
}

fn has_subquery(expr: &Expr) -> bool {
    expr.exists(|expr| {
        Ok(matches!(
            expr,
            Expr::ScalarSubquery(_)
                | Expr::InSubquery(_)
                | Expr::Exists(_)
                | Expr::SetComparison(_)
        ))
    })
    .unwrap_or(true)
}

#[cfg(test)]
mod tests {
    use arrow::array::{Float64Array, Int64Array, RecordBatch, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::util::pretty::pretty_format_batches;
    use datafusion::datasource::{MemTable, provider_as_source};
    use datafusion::execution::SessionStateBuilder;
    use datafusion::functions_aggregate::expr_fn::{avg, max, min, sum};
    use datafusion::optimizer::Optimizer;
    use datafusion::prelude::SessionContext;
    use datafusion_expr::{TableSource, col, lit, out_ref_col, scalar_subquery};

    use super::*;

    struct Tables {
        lineitem: Arc<dyn TableSource>,
        copy: Arc<dyn TableSource>,
        part: Arc<dyn TableSource>,
    }

    fn tables() -> Result<Tables> {
        let lineitem = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("l_partkey", DataType::Int64, true),
                Field::new("l_quantity", DataType::Int64, true),
                Field::new("l_price", DataType::Float64, true),
            ])),
            vec![
                Arc::new(Int64Array::from(vec![
                    Some(1),
                    Some(1),
                    Some(1),
                    Some(2),
                    Some(2),
                    Some(3),
                    Some(3),
                    Some(3),
                    Some(3),
                    Some(4),
                    None,
                    None,
                ])),
                Arc::new(Int64Array::from(vec![1, 5, 9, 2, 8, 1, 2, 3, 10, 7, 1, 9])),
                Arc::new(Float64Array::from(
                    (0..12).map(|i| f64::from(i) + 0.5).collect::<Vec<_>>(),
                )),
            ],
        )?;
        let part = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("p_partkey", DataType::Int64, true),
                Field::new("p_brand", DataType::Utf8, true),
            ])),
            vec![
                Arc::new(Int64Array::from(vec![1, 1, 2, 3, 4])),
                Arc::new(StringArray::from(vec!["a", "a", "b", "a", "b"])),
            ],
        )?;
        let source = |batch: &RecordBatch| -> Result<Arc<dyn TableSource>> {
            Ok(provider_as_source(Arc::new(MemTable::try_new(
                batch.schema(),
                vec![vec![batch.clone()]],
            )?)))
        };
        Ok(Tables {
            lineitem: source(&lineitem)?,
            copy: source(&lineitem)?,
            part: source(&part)?,
        })
    }

    fn scan(name: &str, source: &Arc<dyn TableSource>) -> Result<LogicalPlanBuilder> {
        LogicalPlanBuilder::scan(name, Arc::clone(source), None)
    }

    fn subquery(
        input: LogicalPlanBuilder,
        key: &str,
        outer: &str,
        aggregate: Expr,
    ) -> Result<Expr> {
        let plan = input
            .filter(col(key).eq(out_ref_col(DataType::Int64, outer)))?
            .aggregate(Vec::<Expr>::new(), vec![aggregate])?
            .build()?;
        let value = plan
            .schema()
            .columns()
            .into_iter()
            .next()
            .map(Expr::Column)
            .ok_or_else(|| internal_datafusion_err!("missing aggregate"))?;
        let plan = LogicalPlanBuilder::from(plan)
            .project(vec![lit(0.5) * value])?
            .build()?;
        Ok(scalar_subquery(Arc::new(plan)))
    }

    fn joined(tables: &Tables, predicate: Expr) -> Result<LogicalPlan> {
        scan("lineitem", &tables.lineitem)?
            .cross_join(scan("part", &tables.part)?.build()?)?
            .filter(predicate)?
            .aggregate(Vec::<Expr>::new(), vec![sum(col("lineitem.l_price"))])?
            .build()
    }

    async fn check(plan: LogicalPlan, rewritten: bool) -> Result<()> {
        let mut outputs = Vec::new();
        for rewrite in [false, true] {
            let mut rules: Vec<Arc<dyn OptimizerRule + Send + Sync>> = Vec::new();
            if rewrite {
                rules.push(Arc::new(ScalarSubqueryToWindow));
            }
            rules.extend(Optimizer::new().rules);
            let ctx = SessionContext::new_with_state(
                SessionStateBuilder::new()
                    .with_default_features()
                    .with_optimizer_rules(rules)
                    .build(),
            );
            let optimized = ctx.state().optimize(&plan)?;
            let window = optimized.exists(|node| Ok(matches!(node, LogicalPlan::Window(_))))?;
            assert_eq!(window, rewrite && rewritten, "{optimized}");
            let batches = ctx
                .execute_logical_plan(plan.clone())
                .await?
                .collect()
                .await?;
            outputs.push(pretty_format_batches(&batches)?.to_string());
        }
        assert_eq!(outputs[0], outputs[1]);
        Ok(())
    }

    #[tokio::test]
    async fn average_over_matching_grouped_counts() -> Result<()> {
        use datafusion::functions_aggregate::count::{count, count_distinct};

        let tables = tables()?;
        let grouped = |source, key, item, field: &str| {
            let plan = scan("lineitem", source)?
                .project(vec![col("l_partkey").alias(key), col(field).alias(item)])?
                .aggregate(
                    vec![col(key)],
                    vec![count(lit(1_i64)), count_distinct(col(item))],
                )?
                .build()?;
            let values = plan.schema().columns();
            let count = Expr::Column(values[1].clone());
            let distinct = Expr::Column(values[2].clone());
            Ok::<_, datafusion_common::DataFusionError>((plan, count + distinct))
        };
        for (source, field, share) in [
            (&tables.lineitem, "l_quantity", true),
            (&tables.copy, "l_quantity", false),
            (&tables.lineitem, "l_partkey", false),
        ] {
            let (outer, count) = grouped(&tables.lineitem, "k", "v", "l_quantity")?;
            let (inner, inner_count) = grouped(source, "other_k", "other_v", field)?;
            let scalar = LogicalPlanBuilder::from(inner)
                .project(vec![
                    datafusion_expr::expr_fn::cast(inner_count, DataType::Float64).alias("r"),
                ])?
                .alias("z")?
                .aggregate(Vec::<Expr>::new(), vec![avg(col("z.r"))])?
                .build()?;
            let having = count.gt_eq(scalar_subquery(Arc::new(scalar)));
            let plan = |predicate| {
                LogicalPlanBuilder::from(outer.clone())
                    .filter(predicate)?
                    .sort(vec![col("k").sort(true, true)])?
                    .build()
            };
            check(plan(having.clone())?, share).await?;
            if share {
                // Removing a group before the window changes the scalar average.
                check(plan(having.and(col("k").gt(lit(2_i64))))?, false).await?;
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn rewrites_average_over_joined_relation() -> Result<()> {
        let tables = tables()?;
        let value = subquery(
            scan("lineitem", &tables.lineitem)?,
            "lineitem.l_partkey",
            "part.p_partkey",
            avg(col("lineitem.l_quantity")),
        )?;
        let plan = joined(
            &tables,
            col("part.p_partkey")
                .eq(col("lineitem.l_partkey"))
                .and(col("part.p_brand").eq(lit("a")))
                .and(col("lineitem.l_quantity").lt(value)),
        )?;
        check(plan, true).await
    }

    #[tokio::test]
    async fn rewrites_extremes_of_the_same_relation() -> Result<()> {
        let tables = tables()?;
        let extreme = |aggregate: Expr| {
            subquery(
                scan("lineitem", &tables.lineitem)?.alias("l2")?,
                "l2.l_partkey",
                "l1.l_partkey",
                aggregate,
            )
        };
        let plan = scan("lineitem", &tables.lineitem)?
            .alias("l1")?
            .filter(
                col("l1.l_quantity")
                    .gt(extreme(max(col("l2.l_quantity")))?)
                    .or(col("l1.l_quantity").lt(extreme(min(col("l2.l_quantity")))?)),
            )?
            .sort(vec![
                col("l1.l_partkey").sort(true, true),
                col("l1.l_quantity").sort(true, true),
            ])?
            .build()?;
        check(plan, true).await
    }

    #[tokio::test]
    async fn keeps_aggregates_that_count_rows() -> Result<()> {
        let tables = tables()?;
        let value = subquery(
            scan("lineitem", &tables.lineitem)?,
            "lineitem.l_partkey",
            "part.p_partkey",
            sum(col("lineitem.l_quantity")),
        )?;
        let plan = joined(
            &tables,
            col("part.p_partkey")
                .eq(col("lineitem.l_partkey"))
                .and(col("lineitem.l_quantity").lt(value)),
        )?;
        check(plan, false).await
    }

    #[tokio::test]
    async fn keeps_outer_predicates_on_other_columns() -> Result<()> {
        let tables = tables()?;
        let value = subquery(
            scan("lineitem", &tables.lineitem)?,
            "lineitem.l_partkey",
            "part.p_partkey",
            avg(col("lineitem.l_quantity")),
        )?;
        let plan = joined(
            &tables,
            col("part.p_partkey")
                .eq(col("lineitem.l_partkey"))
                .and(col("lineitem.l_quantity").gt(lit(1_i64)))
                .and(col("lineitem.l_quantity").lt(value)),
        )?;
        check(plan, false).await
    }

    #[tokio::test]
    async fn keeps_other_table_sources() -> Result<()> {
        let tables = tables()?;
        let value = subquery(
            scan("lineitem", &tables.copy)?,
            "lineitem.l_partkey",
            "part.p_partkey",
            avg(col("lineitem.l_quantity")),
        )?;
        let plan = joined(
            &tables,
            col("part.p_partkey")
                .eq(col("lineitem.l_partkey"))
                .and(col("lineitem.l_quantity").lt(value)),
        )?;
        check(plan, false).await
    }

    #[tokio::test]
    async fn keeps_keys_the_outer_query_does_not_bind() -> Result<()> {
        let tables = tables()?;
        let value = subquery(
            scan("lineitem", &tables.lineitem)?,
            "lineitem.l_partkey",
            "part.p_partkey",
            avg(col("lineitem.l_quantity")),
        )?;
        let plan = joined(
            &tables,
            col("part.p_brand")
                .eq(lit("a"))
                .and(col("lineitem.l_quantity").lt(value)),
        )?;
        check(plan, false).await
    }
}
