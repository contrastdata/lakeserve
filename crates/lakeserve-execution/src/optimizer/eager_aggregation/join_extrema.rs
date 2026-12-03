//! For a fixed integer x, x+y, x-y, y-x and x*y reach their extrema at
//! the endpoints of y. Summarize y by join key and evaluate both endpoints
//! on matched rows: even the endpoint that loses can raise ANSI overflow.

use std::sync::Arc;

use datafusion::common::{Column, Result, ScalarValue};
use datafusion::functions::expr_fn::{coalesce, greatest, least};
use datafusion::functions_aggregate::expr_fn::{count, max, min, sum};
use datafusion::functions_aggregate::min_max::{Max, Min};
use datafusion::logical_expr::utils::split_conjunction;
use datafusion::logical_expr::{
    Aggregate, Expr, Join, JoinType, LogicalPlan, Operator, Projection, col, lit,
};
use lakeserve_function::scalar::math::spark_checked_arithmetic::SparkCheckedArithmetic;

use super::{
    Bounds, MIN_REDUCTION, Pushable, Side, Split, join_input, pre_aggregation_groups,
    pushable_aggregates, table_scan,
};

pub(super) fn rewrite(agg: &Aggregate, bounds: &Bounds) -> Result<Option<LogicalPlan>> {
    let Some(join) = join_input(agg) else {
        return Ok(None);
    };
    if join.join_type != JoinType::Inner
        || join.on.is_empty()
        || !join
            .on
            .iter()
            .all(|(l, r)| matches!((l, r), (Expr::Column(_), Expr::Column(_))))
        || join.filter.is_some()
        || join.null_aware
    {
        return Ok(None);
    }
    // Grouping expressions must be invariant within each summarized key.
    let groups: Option<Vec<_>> = agg
        .group_expr
        .iter()
        .map(|expr| match expr.clone().unalias() {
            Expr::Column(c) => Some(c),
            _ => None,
        })
        .collect();
    let Some(groups) = groups else {
        return Ok(None);
    };
    let Some(funcs) = pushable_aggregates(agg, &|_| true) else {
        return Ok(None);
    };
    let has_checked_extremum = funcs.iter().any(|p| {
        (p.func.func.inner().is::<Min>() || p.func.func.inner().is::<Max>())
            && matches!(p.func.params.args.as_slice(), [Expr::ScalarFunction(f)] if f.func.inner().is::<SparkCheckedArithmetic>())
    });
    if !has_checked_extremum {
        return Ok(None);
    }
    for side in [Side::Right, Side::Left] {
        let Some(keys) = pre_aggregation_groups(join, side, &groups) else {
            continue;
        };
        let input = side.input(join);
        // Eliminate a source of fanout only when its keys fit the existing eager
        // aggregation budget and each partition is expected to shrink substantially.
        if !pays(input, &keys, bounds) {
            continue;
        }
        if let Some(rewritten) = rewrite_side(agg, join, side, keys, &funcs)? {
            return Ok(Some(rewritten));
        }
    }
    Ok(None)
}

fn rewrite_side(
    agg: &Aggregate,
    join: &Join,
    side: Side,
    keys: Vec<Column>,
    funcs: &[Pushable<'_>],
) -> Result<Option<LogicalPlan>> {
    let mut partial = vec![];
    let mut finals = vec![];

    let mut outputs: Vec<_> = agg.schema.columns().into_iter().map(Expr::Column).collect();
    for (i, p) in funcs.iter().enumerate() {
        let [arg] = p.func.params.args.as_slice() else {
            return Ok(None);
        };
        let output = agg.group_expr.len() + i;
        let (qualifier, field) = agg.schema.qualified_field(output);
        let alias = |suffix| format!("__eager_endpoint_{i}_{suffix}");
        let expression = match (p.split, arg) {
            (Split::CountThenSum, Expr::Literal(v, _)) if !v.is_null() => {
                partial.push(count(lit(1_i64)).alias(alias("n")));
                outputs[output] = coalesce(vec![outputs[output].clone(), lit(0_i64)])
                    .alias_qualified(qualifier.cloned(), field.name());
                sum(col(alias("n")))
            }
            (Split::Same, Expr::ScalarFunction(f))
                if f.func.inner().is::<SparkCheckedArithmetic>() =>
            {
                let largest = p.func.func.inner().is::<Max>();
                if !largest && !p.func.func.inner().is::<Min>() {
                    return Ok(None);
                }
                let [Expr::Column(a), Expr::Column(b)] = f.args.as_slice() else {
                    return Ok(None);
                };
                let within = side.input(join).schema();
                let opposite = side.other().input(join).schema();
                let (idx, y) = if within.has_column(a) && opposite.has_column(b) {
                    (0, a)
                } else if within.has_column(b) && opposite.has_column(a) {
                    (1, b)
                } else {
                    return Ok(None);
                };
                partial.push(min(Expr::Column(y.clone())).alias(alias("min")));
                partial.push(max(Expr::Column(y.clone())).alias(alias("max")));
                let endpoints = ["min", "max"]
                    .map(|suffix| {
                        let mut f = f.clone();
                        f.args[idx] = col(alias(suffix));
                        Expr::ScalarFunction(f)
                    })
                    .to_vec();

                if largest {
                    max(greatest(endpoints))
                } else {
                    min(least(endpoints))
                }
            }
            _ => return Ok(None),
        };
        finals.push(expression.alias_qualified(qualifier.cloned(), field.name()));
    }
    if partial.iter().any(|expr| {
        join.schema
            .fields()
            .iter()
            .any(|f| f.name() == &expr.schema_name().to_string())
    }) {
        return Ok(None);
    }
    let reduced = Arc::new(LogicalPlan::Aggregate(Aggregate::try_new(
        Arc::clone(side.input(join)),
        keys.into_iter().map(Expr::Column).collect(),
        partial,
    )?));
    let (left, right) = match side {
        Side::Right => (Arc::clone(&join.left), reduced),
        Side::Left => (reduced, Arc::clone(&join.right)),
    };
    let joined = LogicalPlan::Join(Join::try_new(
        left,
        right,
        join.on.clone(),
        None,
        join.join_type,
        join.join_constraint,
        join.null_equality,
        false,
    )?);
    let aggregated = LogicalPlan::Aggregate(Aggregate::try_new(
        Arc::new(joined),
        agg.group_expr.clone(),
        finals,
    )?);
    let projection = Projection::try_new(outputs, Arc::new(aggregated))?;
    if projection.schema.as_ref() == agg.schema.as_ref() {
        return Ok(Some(LogicalPlan::Projection(projection)));
    }
    Ok(None)
}

fn pays(input: &LogicalPlan, keys: &[Column], bounds: &Bounds) -> bool {
    let Some(scan) = table_scan(input) else {
        return false;
    };
    let Some(&rows) = scan.statistics.num_rows.get_value() else {
        return false;
    };
    let mut groups = 1_u64;
    for key in keys {
        let Some(&i) = scan.columns.get(&key.name) else {
            return false;
        };
        let stats = &scan.statistics.column_statistics[i];
        let ndv = stats
            .distinct_count
            .get_value()
            .map(|&n| n as u64)
            .or_else(|| {
                let lo = stats.min_value.get_value()?;
                if !lo.data_type().is_integer() {
                    return None;
                }
                lo.distance_u64(stats.max_value.get_value()?)?
                    .checked_add(1)
            });
        let ndv = ndv.into_iter().chain(filtered_domain(input, i)).min();
        let Some(ndv) = ndv else { return false };
        groups = groups.saturating_mul(ndv.saturating_add(1));
    }
    let rows = if scan.filters.is_empty() {
        rows as u64
    } else {
        rows as u64 / super::FILTERED_SHARE
    };
    groups <= bounds.max_groups && groups.saturating_mul(MIN_REDUCTION) <= rows / bounds.partitions
}

// Iceberg snapshots can carry row counts without column statistics. A bounded
// integer scan predicate then supplies an upper bound on the number of keys.
fn filtered_domain(mut input: &LogicalPlan, index: usize) -> Option<u64> {
    let scan = loop {
        match input {
            LogicalPlan::SubqueryAlias(a) => input = &a.input,
            LogicalPlan::Projection(p) => input = &p.input,
            LogicalPlan::Filter(f) => input = &f.input,
            LogicalPlan::TableScan(s) => break s,
            _ => return None,
        }
    };
    let schema = scan.source.schema();
    let name = schema.field(index).name();
    let mut lo: Option<&ScalarValue> = None;
    let mut hi: Option<&ScalarValue> = None;
    for predicate in scan.filters.iter().flat_map(split_conjunction) {
        let Expr::BinaryExpr(e) = predicate else {
            continue;
        };
        let (Expr::Column(c), Expr::Literal(v, _)) = (e.left.as_ref(), e.right.as_ref()) else {
            continue;
        };
        if c.name != *name || !v.data_type().is_integer() {
            continue;
        }
        match e.op {
            Operator::Eq => return Some(1),
            Operator::GtEq | Operator::Gt => {
                lo = Some(lo.map_or(v, |old| if old > v { old } else { v }))
            }
            Operator::LtEq | Operator::Lt => {
                hi = Some(hi.map_or(v, |old| if old < v { old } else { v }))
            }
            _ => {}
        }
    }
    lo?.distance_u64(hi?)?.checked_add(1)
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch};
    use datafusion::common::internal_err;
    use datafusion::logical_expr::ScalarUDF;
    use datafusion::prelude::SessionContext;

    use super::*;

    #[tokio::test]
    #[expect(clippy::expect_used)]
    async fn preserves_both_endpoints_null_groups_and_multiplicity() -> Result<()> {
        let ctx = SessionContext::new();
        for (op, x, y, largest, overflow) in [
            (
                Operator::Plus,
                -2,
                vec![Some(-3), Some(5), Some(5), None],
                true,
                false,
            ),
            (
                Operator::Multiply,
                -2,
                vec![Some(-3), Some(5), Some(5), None],
                false,
                false,
            ),
            (Operator::Minus, -2, vec![None, None], true, false),
            (Operator::Plus, 2, vec![], true, false),
            // MAX could discard the underflow. MIN could discard the overflow.
            (
                Operator::Plus,
                -2,
                vec![Some(i64::MIN + 1), Some(5)],
                true,
                true,
            ),
            (
                Operator::Minus,
                2,
                vec![Some(i64::MIN + 1), Some(5)],
                false,
                true,
            ),
        ] {
            let array = |values: Vec<Option<i64>>| Arc::new(Int64Array::from(values)) as ArrayRef;
            let l = ctx.read_batch(RecordBatch::try_from_iter([
                ("k", array(vec![Some(1)])),
                ("x", array(vec![Some(x)])),
            ])?)?;
            let mut keys = vec![Some(1); y.len()];
            keys.push(Some(2));
            let mut values = y;
            values.push(Some(i64::MIN + 1));
            let r = ctx.read_batch(RecordBatch::try_from_iter([
                ("j", array(keys)),
                ("y", array(values)),
            ])?)?;
            let udf = SparkCheckedArithmetic::new(op)
                .map(ScalarUDF::from)
                .expect("supported operator");
            let expression = udf.call(vec![col("x"), col("y")]);
            let plan = l
                .join(r, JoinType::Inner, &["k"], &["j"], None)?
                .aggregate(
                    vec![],
                    vec![
                        (if largest {
                            max(expression)
                        } else {
                            min(expression)
                        })
                        .alias("extremum"),
                        count(lit(1_i64)).alias("n"),
                    ],
                )?
                .into_unoptimized_plan();
            let LogicalPlan::Aggregate(a) = &plan else {
                return internal_err!("missing aggregate");
            };
            let Some(join) = join_input(a) else {
                return internal_err!("missing join");
            };
            let Some(funcs) = pushable_aggregates(a, &|_| true) else {
                return internal_err!("missing aggregates");
            };
            let group = pre_aggregation_groups(join, Side::Right, &[]).expect("column join");
            let rewritten =
                rewrite_side(a, join, Side::Right, group, &funcs)?.expect("eligible aggregate");
            let expected = ctx.execute_logical_plan(plan).await?.collect().await;
            let actual = ctx.execute_logical_plan(rewritten).await?.collect().await;
            if overflow {
                assert!(expected.is_err() && actual.is_err());
            } else {
                assert_eq!(expected?, actual?);
            }
        }
        Ok(())
    }
}
