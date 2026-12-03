//! Top-1 per group fused with the group's totals: a first row per key joined to aggregates over
//! the same rows becomes one aggregation, with the first row's value taken by `MIN_BY`:
//!
//! ```sql
//! SELECT f.k, f.v, g.n, g.s
//! FROM (SELECT k, v FROM (SELECT k, v, ROW_NUMBER() OVER (PARTITION BY k ORDER BY a, b) AS rn
//!                         FROM t) WHERE rn = 1) f
//! JOIN (SELECT k, COUNT(*) AS n, SUM(x) AS s FROM t GROUP BY k) g ON f.k = g.k
//! -- becomes
//! SELECT k, MIN_BY(v, STRUCT(a, b)), COUNT(*), SUM(x) FROM t GROUP BY k HAVING k IS NOT NULL
//! ```
//!
//! Both sides read the same rows: the same table scan, unfiltered and without a limit, grouped
//! and partitioned by the same key. A row with the least ordering tuple is one that
//! `ROW_NUMBER` may rank first (either of a tie), and the inner join drops a null key, as the
//! added filter does. The ordering must be ascending with nulls first over integer, date or
//! timestamp columns, so that comparing the tuples orders rows as the window does. The first
//! row's value is evaluated on every row, so it may only use columns, literals, comparisons,
//! `CASE` and null tests, which cannot fail, and must be an integer, boolean or string. The
//! totals may only be plain `COUNT` and `SUM` of columns, literals, or narrow integers cast to
//! `Int64`. There is no cost gate: the rewrite reads the table once instead of twice and
//! removes the join.

use std::sync::Arc;

use arrow::datatypes::DataType;
use datafusion::functions_aggregate::count::Count;
use datafusion::functions_aggregate::sum::Sum;
use datafusion::functions_window::row_number::RowNumber;
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{Column, DFSchema, NullEquality, Result, ScalarValue};
use datafusion_expr::logical_plan::{Join, Projection, TableScanBuilder};
use datafusion_expr::{
    AggregateUDF, Expr, ExprSchemable, JoinConstraint, JoinType, LogicalPlan, LogicalPlanBuilder,
    Operator, ScalarUDF, WindowFunctionDefinition,
};
use lakeserve_function::aggregate::max_min_by::MinByFunction;
use lakeserve_function::scalar::struct_function::StructFunction;

use crate::scalar_subquery_window::{base_relation, column_projection, same_scan};

/// The rewrite described in the module documentation.
#[derive(Debug)]
pub(crate) struct FuseRankedGroup;

impl OptimizerRule for FuseRankedGroup {
    fn name(&self) -> &str {
        "fuse_ranked_group"
    }
    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }
    fn rewrite(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        if let LogicalPlan::Join(join) = &plan
            && let Some(rewritten) = fuse(join, config)?
        {
            return Ok(Transformed::yes(rewritten));
        }
        Ok(Transformed::no(plan))
    }
}

fn bind(expr: Expr, schema: &DFSchema, values: &[Expr]) -> Result<Expr> {
    Ok(expr
        .transform(|e| match &e {
            Expr::Column(c) => Ok(Transformed::yes(values[schema.index_of_column(c)?].clone())),
            _ => Ok(Transformed::no(e)),
        })?
        .data)
}

fn column_index(schema: &DFSchema, e: &Expr) -> Option<usize> {
    if let Expr::Column(c) = e {
        schema.index_of_column(c).ok()
    } else {
        None
    }
}

// Inline the projections between the rank filter and its window. The payload
// can be computed before ranking only when evaluating it on losing rows is safe.
fn project_expr(mut p: &LogicalPlan, mut e: Expr) -> Result<(&LogicalPlan, Expr)> {
    loop {
        let (input, exprs) = match p {
            LogicalPlan::Projection(proj) => (
                &proj.input,
                proj.expr
                    .iter()
                    .cloned()
                    .map(|v| v.unalias_nested().data)
                    .collect::<Vec<_>>(),
            ),
            LogicalPlan::SubqueryAlias(a) => (
                &a.input,
                a.input
                    .schema()
                    .columns()
                    .into_iter()
                    .map(Expr::Column)
                    .collect(),
            ),
            _ => return Ok((p, e)),
        };
        e = bind(e, p.schema(), &exprs)?;
        p = input;
    }
}

fn total_payload(expr: &Expr) -> Result<bool> {
    let mut safe = true;
    expr.apply(|e| {
        safe &= match e {
            Expr::Column(_)
            | Expr::Literal(_, _)
            | Expr::Case(_)
            | Expr::IsNull(_)
            | Expr::IsNotNull(_) => true,
            Expr::Cast(c) => {
                matches!(&*c.expr,Expr::Literal(v,_) if v.cast_to(c.field.data_type()).is_ok())
            }
            Expr::BinaryExpr(b) => matches!(
                b.op,
                Operator::Eq
                    | Operator::NotEq
                    | Operator::Gt
                    | Operator::Lt
                    | Operator::GtEq
                    | Operator::LtEq
            ),
            _ => false,
        };
        Ok(if safe {
            TreeNodeRecursion::Continue
        } else {
            TreeNodeRecursion::Stop
        })
    })?;
    Ok(safe)
}

fn simple_total(expr: &Expr, schema: &DFSchema) -> bool {
    let Expr::AggregateFunction(f) = expr else {
        return false;
    };
    let p = &f.params;
    (f.func.inner().is::<Count>() || f.func.inner().is::<Sum>())
        && !p.distinct
        && p.order_by.is_empty()
        && p.filter.is_none()
        && p.args.iter().all(|v| match v {
            Expr::Column(_) | Expr::Literal(_, _) => true,
            Expr::Cast(c) => {
                matches!(&*c.expr, Expr::Column(_))
                    && *c.field.data_type() == DataType::Int64
                    && matches!(
                        c.expr.get_type(schema),
                        Ok(DataType::Int8
                            | DataType::Int16
                            | DataType::Int32
                            | DataType::UInt8
                            | DataType::UInt16
                            | DataType::UInt32)
                    )
            }
            _ => false,
        })
}

fn fuse(join: &Join, config: &dyn OptimizerConfig) -> Result<Option<LogicalPlan>> {
    if join.join_type != JoinType::Inner
        || join.join_constraint != JoinConstraint::On
        || join.null_equality != NullEquality::NullEqualsNothing
    {
        return Ok(None);
    }
    let (lk, rk) = match (&join.on[..], &join.filter) {
        ([(l, r)], None) => (l, r),
        ([], Some(Expr::BinaryExpr(b))) if b.op == Operator::Eq => (&*b.left, &*b.right),
        _ => return Ok(None),
    };
    let (Some(li), Some(ri)) = (
        column_index(join.left.schema(), lk),
        column_index(join.right.schema(), rk),
    ) else {
        return Ok(None);
    };
    let Some((LogicalPlan::Aggregate(agg), right_cols)) = column_projection(&join.right) else {
        return Ok(None);
    };
    if join.left.schema().fields().len() != 2 {
        return Ok(None);
    }
    let left_cols = join.left.schema().columns();
    let (filtered, left_key) = project_expr(&join.left, Expr::Column(left_cols[li].clone()))?;
    let (_, left_payload) = project_expr(&join.left, Expr::Column(left_cols[1 - li].clone()))?;
    let LogicalPlan::Filter(filter) = filtered else {
        return Ok(None);
    };
    let [key] = agg.group_expr.as_slice() else {
        return Ok(None);
    };
    if !matches!(key, Expr::Column(_))
        || right_cols[ri] != 0
        || !agg
            .aggr_expr
            .iter()
            .all(|e| simple_total(e, agg.input.schema()))
    {
        return Ok(None);
    }
    let Expr::BinaryExpr(eq) = &filter.predicate else {
        return Ok(None);
    };
    if eq.op != Operator::Eq
        || !matches!(
            &*eq.right,
            Expr::Literal(
                ScalarValue::UInt64(Some(1))
                    | ScalarValue::Int32(Some(1))
                    | ScalarValue::Int64(Some(1)),
                _
            )
        )
    {
        return Ok(None);
    }
    let (window, rank_col) = project_expr(&filter.input, (*eq.left).clone())?;
    let LogicalPlan::Window(win) = window else {
        return Ok(None);
    };
    let [Expr::WindowFunction(w)] = win.window_expr.as_slice() else {
        return Ok(None);
    };
    let [partition] = w.params.partition_by.as_slice() else {
        return Ok(None);
    };
    if !matches!(partition, Expr::Column(_))
        || !matches!(&w.fun,WindowFunctionDefinition::WindowUDF(f) if f.inner().is::<RowNumber>())
        || column_index(window.schema(), &rank_col) != Some(win.input.schema().fields().len())
        || w.params.order_by.is_empty()
        || !w
            .params
            .order_by
            .iter()
            .all(|s| s.asc && s.nulls_first && matches!(s.expr, Expr::Column(_)))
    {
        return Ok(None);
    }
    let (Some((ws, wi)), Some((gs, gi))) = (base_relation(&win.input), base_relation(&agg.input))
    else {
        return Ok(None);
    };
    let wfull = TableScanBuilder::from(ws.clone())
        .with_projection(None)
        .build()?;
    let gfull = TableScanBuilder::from(gs.clone())
        .with_projection(None)
        .build()?;
    if !same_scan(&wfull, &gfull)
        || ws.fetch.is_some()
        || !ws.filters.is_empty()
        || ws.source.get_logical_plan().is_some()
    {
        return Ok(None);
    }
    for s in &w.params.order_by {
        let ty = s.expr.get_type(win.input.schema())?;
        if !(ty.is_integer()
            || matches!(
                ty,
                DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, _)
            ))
        {
            return Ok(None);
        }
    }
    let columns = |indices: &[usize], schema: &DFSchema| {
        let scan_cols = schema.columns();
        indices
            .iter()
            .map(|&i| Expr::Column(scan_cols[i].clone()))
            .collect::<Vec<_>>()
    };
    let wcols = columns(&wi, &ws.projected_schema);
    let acols = columns(&gi, &gs.projected_schema);
    let group = bind(key.clone(), agg.input.schema(), &acols)?;
    let part = bind(partition.clone(), win.input.schema(), &wcols)?;
    let (_, match_key) = project_expr(&filter.input, left_key)?;
    let (_, value) = project_expr(&filter.input, left_payload)?;
    if part != group
        || match_key != *partition
        || !total_payload(&value)?
        || value
            .column_refs()
            .iter()
            .any(|c| win.input.schema().index_of_column(c).is_err())
    {
        return Ok(None);
    }
    let payload = bind(value, win.input.schema(), &wcols)?;
    let ty = payload.get_type(&gfull.projected_schema)?;
    if !(ty.is_integer()
        || matches!(
            ty,
            DataType::Boolean | DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
        ))
    {
        return Ok(None);
    }
    let order = w
        .params
        .order_by
        .iter()
        .map(|s| bind(s.expr.clone(), win.input.schema(), &wcols))
        .collect::<Result<Vec<_>>>()?;
    let order = ScalarUDF::from(StructFunction::new(
        (0..order.len()).map(|i| format!("key{i}")).collect(),
    ))
    .call(order);
    let first = AggregateUDF::from(MinByFunction::new()).call(vec![payload, order]);
    let mut aggs = agg
        .aggr_expr
        .iter()
        .enumerate()
        .map(|(i, e)| {
            // Projection aliases may map two distinct arguments to the same scan field.
            let column = Column::from(agg.schema.qualified_field(i + 1));
            Ok(bind(e.clone(), agg.input.schema(), &acols)?
                .alias_qualified(column.relation, column.name))
        })
        .collect::<Result<Vec<_>>>()?;
    let alias = config.alias_generator().next("__first");
    if agg.schema.has_column_with_unqualified_name(&alias)
        || gs.projected_schema.has_column_with_unqualified_name(&alias)
    {
        return Ok(None);
    }
    aggs.push(first.alias(alias));
    let grouped = LogicalPlanBuilder::from(LogicalPlan::TableScan(gfull))
        .aggregate(
            vec![group.alias_qualified(
                agg.schema.qualified_field(0).0.cloned(),
                agg.schema.field(0).name(),
            )],
            aggs,
        )?
        .build()?;
    let cols = grouped.schema().columns();
    let mut output = Vec::new();
    for (i, field) in join.schema.iter().enumerate() {
        let j = if i == li {
            0
        } else if i < 2 {
            cols.len() - 1
        } else {
            right_cols[i - 2]
        };
        output.push(Expr::Column(cols[j].clone()).alias_qualified_with_metadata(
            field.0.cloned(),
            field.1.name(),
            Some(field.1.metadata().into()),
        ));
    }
    let filtered = LogicalPlanBuilder::from(grouped)
        .filter(Expr::Column(cols[0].clone()).is_not_null())?
        .build()?;
    Ok(Some(LogicalPlan::Projection(
        Projection::try_new_with_schema(output, Arc::new(filtered), Arc::clone(&join.schema))?,
    )))
}

#[cfg(test)]
mod tests {
    use arrow::array::{Array, ArrayRef, AsArray, Int32Array, RecordBatch};
    use arrow::datatypes::{Int32Type, Int64Type};
    use datafusion::datasource::{MemTable, provider_as_source};
    use datafusion::functions_aggregate::expr_fn::{count, sum};
    use datafusion::functions_window::expr_fn::row_number;
    use datafusion::optimizer::OptimizerContext;
    use datafusion::prelude::{SessionContext, col, lit};
    use datafusion_expr::ExprFunctionExt;

    use super::*;

    #[tokio::test]
    async fn shares_only_the_same_first_row_and_grouping() -> Result<()> {
        let ctx = SessionContext::new();
        let ints = |v| Arc::new(Int32Array::from(v)) as ArrayRef;
        let batch = RecordBatch::try_from_iter([
            (
                "k",
                ints(vec![
                    Some(1),
                    Some(1),
                    Some(2),
                    Some(2),
                    None,
                    None,
                    Some(3),
                    Some(3),
                    Some(4),
                ]),
            ),
            (
                "t",
                ints(vec![
                    None,
                    Some(0),
                    Some(0),
                    Some(0),
                    None,
                    None,
                    None,
                    None,
                    None,
                ]),
            ),
            (
                "seq",
                ints(vec![
                    Some(2),
                    Some(1),
                    None,
                    Some(0),
                    None,
                    None,
                    None,
                    None,
                    None,
                ]),
            ),
            (
                "v",
                ints(vec![
                    None,
                    Some(7),
                    Some(8),
                    Some(5),
                    Some(9),
                    None,
                    Some(26),
                    Some(27),
                    None,
                ]),
            ),
        ])?;
        let source = || -> Result<_> {
            Ok(provider_as_source(Arc::new(MemTable::try_new(
                batch.schema(),
                vec![vec![batch.clone()]],
            )?)))
        };
        let events = source()?;
        let other = source()?;
        for (table, rank, ascending, payload, share) in [
            ("events", 1u64, true, col("v"), true),
            ("other", 1, true, col("v"), false),
            ("events", 2, true, col("v"), false),
            ("events", 1, false, col("v"), false),
            ("events", 1, true, lit(8) / (col("v") - lit(7)), false),
        ] {
            let input = LogicalPlanBuilder::scan("events", Arc::clone(&events), None)?;
            let row = row_number()
                .partition_by(vec![col("k")])
                .order_by(vec![
                    col("t").sort(ascending, true),
                    col("seq").sort(true, true),
                ])
                .build()?;
            let window = input.window(vec![row])?.build()?;
            let number = Expr::Column(Column::from(window.schema().qualified_field(4)));
            let ranked = LogicalPlanBuilder::from(window)
                .project(vec![col("k"), payload.alias("winner"), number.alias("rn")])?
                .filter(col("rn").eq(lit(rank)))?
                .project(vec![col("k"), col("winner")])?
                .alias("f")?;
            let grouped_source = if table == "events" { &events } else { &other };
            let g = LogicalPlanBuilder::scan(table, Arc::clone(grouped_source), None)?
                .aggregate(vec![col("k")], vec![count(lit(1)), sum(col("v"))])?
                .alias("g")?
                .build()?;
            let fields = g.schema().columns();
            let plan = ranked
                .join(g, JoinType::Inner, (vec!["f.k"], vec!["g.k"]), None)?
                .project(vec![
                    col("f.k"),
                    col("f.winner"),
                    Expr::Column(fields[1].clone()),
                    Expr::Column(fields[2].clone()),
                ])?
                .sort(vec![col("f.k").sort(true, true)])?
                .build()?;
            let rewrite = plan
                .clone()
                .transform_up(|p| FuseRankedGroup.rewrite(p, &OptimizerContext::new()))?;
            assert_eq!(rewrite.transformed, share, "{}", plan.display_indent());
            if share {
                for p in [plan, rewrite.data] {
                    let batches = ctx.execute_logical_plan(p).await?.collect().await?;
                    let mut keys = Vec::new();
                    for batch in batches {
                        let k = batch.column(0).as_primitive::<Int32Type>();
                        let winner = batch.column(1).as_primitive::<Int32Type>();
                        let n = batch.column(2).as_primitive::<Int64Type>();
                        let sum = batch.column(3).as_primitive::<Int64Type>();
                        for i in 0..batch.num_rows() {
                            assert!(!k.is_null(i));
                            keys.push(k.value(i));
                            match k.value(i) {
                                1 => assert!(
                                    winner.is_null(i) && n.value(i) == 2 && sum.value(i) == 7
                                ),
                                2 => assert!(
                                    winner.value(i) == 8 && n.value(i) == 2 && sum.value(i) == 13
                                ),
                                // Both all-null order tuples tie. Either complete winning row
                                // is valid.
                                3 => assert!(
                                    matches!(winner.value(i), 26 | 27)
                                        && n.value(i) == 2
                                        && sum.value(i) == 53
                                ),
                                4 => {
                                    assert!(winner.is_null(i) && n.value(i) == 1 && sum.is_null(i))
                                }
                                _ => unreachable!(),
                            }
                        }
                    }
                    assert_eq!(keys, vec![1, 2, 3, 4]);
                }
            }
        }
        Ok(())
    }
}
