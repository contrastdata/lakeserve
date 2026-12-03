//! Subquery elimination by window aggregation (WinMagic; Zuzarte et al., "WinMagic: Subquery
//! Elimination Using Window Aggregation", SIGMOD 2003) for groups whose sum is the extreme one:
//!
//! ```sql
//! SELECT k, s FROM (SELECT k, SUM(v) AS s FROM t GROUP BY k)
//! WHERE s = (SELECT MAX(s) FROM (SELECT k, SUM(v) AS s FROM t GROUP BY k))
//! ```
//!
//! becomes one aggregation ranked by its sum: `s IS NOT NULL`, `RANK() OVER (ORDER BY s DESC)`,
//! and `rank <= 1`, with `MIN` ranking ascending. The scalar subquery reads the same grouped
//! relation a second time, so its value is the extreme of the outer rows' non-null sums, and the
//! rows equal to it are those of rank 1, ties included.
//!
//! This holds only when both copies compute the same sums. The rule therefore requires the
//! same `SUM` over an integer or decimal argument (exact, independent of row order), no
//! volatile or correlated expression, and inputs that read the same Iceberg scan object (which
//! pins one snapshot) or the same literal `VALUES`. There is no cost gate: the rewrite removes
//! the second scan and aggregation, and the window group limit can then drop losing rows
//! before sorting.

use std::any::Any;
use std::sync::Arc;

use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{Column, Result};
use datafusion::functions_aggregate::min_max::{Max, Min};
use datafusion::functions_aggregate::sum::Sum;
use datafusion::functions_window::expr_fn::rank;
use datafusion::logical_expr::expr::AggregateFunction;
use datafusion::logical_expr::{
    Expr, ExprFunctionExt, ExprSchemable, Filter, LogicalPlan, LogicalPlanBuilder, Operator, lit,
};
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use lakeserve_iceberg::IcebergTableSource;

#[derive(Debug)]
pub struct GroupedExtrema;

impl OptimizerRule for GroupedExtrema {
    fn name(&self) -> &str {
        "grouped_extrema"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        if let LogicalPlan::Filter(filter) = &plan
            && let Some((column, ascending)) = grouped_extreme(filter)
        {
            let key = Expr::Column(column);
            let name = loop {
                let name = config.alias_generator().next("__lakeserve_extreme_rank");
                if !filter
                    .input
                    .schema()
                    .has_column_with_unqualified_name(&name)
                {
                    break name;
                }
            };
            let ranked = rank()
                .order_by(vec![key.clone().sort(ascending, false)])
                .build()?;
            let output = LogicalPlanBuilder::from(Arc::clone(&filter.input))
                .filter(key.is_not_null())?
                .window(vec![ranked.alias(&name)])?
                .filter(Expr::Column(Column::from_name(name)).lt_eq(lit(1u64)))?
                .project(
                    filter
                        .input
                        .schema()
                        .columns()
                        .into_iter()
                        .map(Expr::Column),
                )?
                .build()?;
            return Ok(Transformed::yes(output));
        }
        Ok(Transformed::no(plan))
    }
}

fn grouped_extreme(filter: &Filter) -> Option<(Column, bool)> {
    let Expr::BinaryExpr(predicate) = &filter.predicate else {
        return None;
    };
    if predicate.op != Operator::Eq {
        return None;
    }
    let (column, scalar) = match (predicate.left.as_ref(), predicate.right.as_ref()) {
        (Expr::Column(column), Expr::ScalarSubquery(scalar))
        | (Expr::ScalarSubquery(scalar), Expr::Column(column)) => (column, scalar),
        _ => return None,
    };
    if !scalar.outer_ref_columns.is_empty() || scalar.subquery.schema().fields().len() != 1 {
        return None;
    }
    let (global, result) = origin(&scalar.subquery, 0)?;
    let LogicalPlan::Aggregate(global) = global else {
        return None;
    };
    if result != 0 || !global.group_expr.is_empty() || global.aggr_expr.len() != 1 {
        return None;
    }
    let (function, arg) = unary_aggregate(&global.aggr_expr[0])?;
    let function = function.func.inner().as_ref() as &dyn Any;
    let ascending = function.is::<Min>();
    if !ascending && !function.is::<Max>() {
        return None;
    }
    let Expr::Column(inner_column) = arg else {
        return None;
    };
    let (inner, inner_index) = origin(
        &global.input,
        global.input.schema().index_of_column(inner_column).ok()?,
    )?;
    let (outer, outer_index) = origin(
        &filter.input,
        filter.input.schema().index_of_column(column).ok()?,
    )?;
    let LogicalPlan::Aggregate(grouped) = outer else {
        return None;
    };
    if outer_index != inner_index
        || outer != inner
        || grouped.group_expr.is_empty()
        || outer_index != grouped.group_expr.len()
        || grouped.aggr_expr.len() != 1
        || !grouped
            .group_expr
            .iter()
            .all(|e| matches!(e, Expr::Column(_)))
    {
        return None;
    }
    let (sum, arg) = unary_aggregate(&grouped.aggr_expr[0])?;
    let ty = arg.get_type(grouped.input.schema()).ok()?;
    if !(sum.func.inner().as_ref() as &dyn Any).is::<Sum>()
        || !(ty.is_integer() || ty.is_decimal())
        || !repeatable(arg)
    {
        return None;
    }
    let LogicalPlan::Aggregate(inner) = inner else {
        return None;
    };
    same_immutable_input(&grouped.input, &inner.input).then(|| (column.clone(), ascending))
}

fn unalias(expr: &Expr) -> &Expr {
    match expr {
        Expr::Alias(alias) => unalias(&alias.expr),
        _ => expr,
    }
}

fn unary_aggregate(expr: &Expr) -> Option<(&AggregateFunction, &Expr)> {
    let Expr::AggregateFunction(function) = unalias(expr) else {
        return None;
    };
    let args = &function.params;
    let [arg] = args.args.as_slice() else {
        return None;
    };
    (!args.distinct
        && args.filter.is_none()
        && args.order_by.is_empty()
        && args.null_treatment.is_none())
    .then_some((function, arg))
}

/// Resolve a named column through aliases and pure column projections. A filter,
/// cast, sample, or limit changes what the scalar sees and cannot be skipped.
fn origin(mut plan: &LogicalPlan, mut index: usize) -> Option<(&LogicalPlan, usize)> {
    loop {
        match plan {
            LogicalPlan::SubqueryAlias(alias) => plan = &alias.input,
            LogicalPlan::Projection(p)
                if p.expr.iter().all(|e| matches!(unalias(e), Expr::Column(_))) =>
            {
                let Expr::Column(c) = unalias(p.expr.get(index)?) else {
                    return None;
                };
                index = p.input.schema().index_of_column(c).ok()?;
                plan = &p.input;
            }
            _ => return Some((plan, index)),
        }
    }
}

/// Logical plan equality does not compare table source identity. Require the exact
/// Iceberg scan object, which pins its snapshot and carries its credential registration.
fn same_immutable_input(left: &LogicalPlan, right: &LogicalPlan) -> bool {
    if !left.expressions().iter().all(repeatable) {
        return false;
    }
    match (left, right) {
        (LogicalPlan::TableScan(a), LogicalPlan::TableScan(b))
            if a.fetch.is_none() && a.filters.iter().all(repeatable) =>
        {
            match (
                a.source.downcast_ref::<IcebergTableSource>(),
                b.source.downcast_ref::<IcebergTableSource>(),
            ) {
                (Some(a), Some(b)) => {
                    Arc::ptr_eq(a.scan(), b.scan()) && a.scan().current_snapshot().is_some()
                }
                _ => false,
            }
        }
        (LogicalPlan::Projection(a), LogicalPlan::Projection(b)) => {
            same_immutable_input(&a.input, &b.input)
        }
        (LogicalPlan::Filter(a), LogicalPlan::Filter(b)) => {
            same_immutable_input(&a.input, &b.input)
        }
        (LogicalPlan::SubqueryAlias(a), LogicalPlan::SubqueryAlias(b)) => {
            same_immutable_input(&a.input, &b.input)
        }
        (LogicalPlan::Values(a), LogicalPlan::Values(_)) => a
            .values
            .iter()
            .flatten()
            .all(|e| matches!(unalias(e), Expr::Literal(..))),
        _ => false,
    }
}

fn repeatable(expr: &Expr) -> bool {
    !expr.is_volatile()
        && !expr.contains_outer()
        && !expr
            .exists(|e| {
                Ok(matches!(
                    e,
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
    use datafusion::arrow::datatypes::DataType;
    use datafusion::arrow::util::pretty::pretty_format_batches;
    use datafusion::common::ScalarValue;
    use datafusion::functions_aggregate::expr_fn::{max, min, sum};
    use datafusion::logical_expr::{cast, col, scalar_subquery};
    use datafusion::prelude::SessionContext;

    use super::*;

    fn grouped(rows: &[(i64, Option<i64>)], value: Expr) -> Result<LogicalPlan> {
        LogicalPlanBuilder::values(
            rows.iter()
                .map(|(id, n)| vec![lit(*id), lit(ScalarValue::Int64(*n))])
                .collect(),
        )?
        .aggregate(vec![col("column1")], vec![sum(value).alias("s")])?
        .build()
    }

    fn extreme(outer: LogicalPlan, inner: LogicalPlan, ascending: bool) -> Result<LogicalPlan> {
        let input = LogicalPlanBuilder::from(inner)
            .project(vec![col("s").alias("inner_sum")])?
            .alias("i")?;
        let aggregate = if ascending {
            min(col("i.inner_sum"))
        } else {
            max(col("i.inner_sum"))
        };
        let scalar = input
            .aggregate(Vec::<Expr>::new(), vec![aggregate.alias("extreme")])?
            .project(vec![col("extreme").alias("result")])?
            .build()?;
        LogicalPlanBuilder::from(outer)
            .alias("o")?
            .filter(col("o.s").eq(scalar_subquery(Arc::new(scalar))))?
            .build()
    }

    #[tokio::test]
    async fn preserves_ties_nulls_and_duplicate_inputs() -> Result<()> {
        let ctx = SessionContext::new();
        for rows in [
            vec![
                (1, Some(2)),
                (1, Some(2)),
                (2, Some(4)),
                (3, Some(-1)),
                (4, None),
            ],
            vec![(1, None), (2, None)],
        ] {
            for ascending in [false, true] {
                let body = grouped(&rows, col("column2"))?;
                let original = extreme(body.clone(), body, ascending)?;
                let rewritten = GroupedExtrema.rewrite(original.clone(), &ctx.state())?;
                assert!(rewritten.transformed);
                let mut outputs = Vec::new();
                for plan in [original, rewritten.data] {
                    let plan = LogicalPlanBuilder::from(plan)
                        .sort(vec![col("column1").sort(true, false)])?
                        .build()?;
                    let rows = ctx.execute_logical_plan(plan).await?.collect().await?;
                    outputs.push(pretty_format_batches(&rows)?.to_string());
                }
                assert_eq!(outputs[0], outputs[1]);
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn does_not_shadow_existing_rank_names() -> Result<()> {
        let body = grouped(&[(7, Some(9)), (8, Some(1))], col("column2"))?;
        let outer = LogicalPlanBuilder::from(body.clone())
            .project([
                col("column1").alias("__lakeserve_extreme_rank_1"),
                col("column1").alias("__lakeserve_extreme_rank_2"),
                col("s"),
            ])?
            .build()?;
        let plan = extreme(outer, body, false)?;
        let ctx = SessionContext::new();
        let rewritten = GroupedExtrema.rewrite(plan.clone(), &ctx.state())?;
        assert!(rewritten.transformed);
        assert_eq!(plan.schema(), rewritten.data.schema());
        let original = ctx.execute_logical_plan(plan).await?.collect().await?;
        let actual = ctx
            .execute_logical_plan(rewritten.data)
            .await?
            .collect()
            .await?;
        assert_eq!(
            pretty_format_batches(&original)?.to_string(),
            pretty_format_batches(&actual)?.to_string()
        );
        Ok(())
    }

    #[test]
    fn requires_the_identical_pinned_iceberg_read() -> Result<()> {
        use lakeserve_iceberg::datasource::scan::IcebergScan;
        use lakeserve_iceberg::spec::types::{NestedField, PrimitiveType, Type};
        use lakeserve_iceberg::spec::{Schema, Snapshot};
        let make_scan = || -> Result<LogicalPlan> {
            let schema = Schema::builder()
                .with_fields([Arc::new(NestedField::optional(
                    1,
                    "id",
                    Type::Primitive(PrimitiveType::Long),
                ))])
                .build()
                .map_err(datafusion::common::DataFusionError::Plan)?;
            let snap = Snapshot::builder()
                .with_snapshot_id(19)
                .with_manifest_list("manifests.avro")
                .build()
                .map_err(datafusion::common::DataFusionError::Plan)?;
            let scan = IcebergScan::new("s3://fixture/t", schema, snap, vec![], 0)?;
            LogicalPlanBuilder::scan("t", Arc::new(IcebergTableSource::new(Arc::new(scan))), None)?
                .build()
        };
        let one = make_scan()?;
        assert!(same_immutable_input(&one, &one));
        let another = make_scan()?;
        // Logical equality alone ignores the scan's credential identity.
        assert_eq!(one, another);
        assert!(!same_immutable_input(&one, &another));
        let predicate = datafusion::functions::math::random()
            .call(vec![])
            .lt(lit(0.5));
        let volatile = LogicalPlanBuilder::from(one).filter(predicate)?.build()?;
        assert!(!same_immutable_input(&volatile, &volatile));
        Ok(())
    }

    #[test]
    fn keeps_distinct_inputs_and_inexact_sums_separate() -> Result<()> {
        let rows = [(1, Some(2)), (2, Some(3))];
        let body = grouped(&rows, col("column2"))?;
        let filtered = LogicalPlanBuilder::from(body.clone())
            .filter(col("column1").eq(lit(1i64)))?
            .build()?;
        let changed = grouped(&[(1, Some(9)), (2, Some(1))], col("column2"))?;
        let inexact = grouped(&rows, cast(col("column2"), DataType::Float64))?;
        for (outer, inner) in [
            (body.clone(), filtered),
            (body, changed),
            (inexact.clone(), inexact),
        ] {
            let plan = extreme(outer, inner, false)?;
            assert!(
                !GroupedExtrema
                    .rewrite(plan, &SessionContext::new().state())?
                    .transformed
            );
        }
        Ok(())
    }
}
