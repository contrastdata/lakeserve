//! Top-N pushed below a key join of grouped results (a "stop after" pushed through a join that
//! cannot drop or repeat rows; Carey and Kossmann, "On Saying 'Enough Already!' in SQL",
//! SIGMOD 1997):
//!
//! ```sql
//! SELECT a.k, a.n, b.m
//! FROM (SELECT k, COUNT(DISTINCT v) AS n FROM t GROUP BY k HAVING n >= 2) a
//! JOIN (SELECT k, COUNT(DISTINCT f) AS m FROM t
//!       WHERE k IN (SELECT k FROM t GROUP BY k HAVING COUNT(DISTINCT v) >= 2)
//!       GROUP BY k) b ON a.k = b.k
//! ORDER BY a.n DESC, a.k LIMIT 10
//! ```
//!
//! becomes the top 10 of `a` first, joined back to the rows of `t` and grouped, so `b`'s
//! aggregates are computed for 10 groups instead of every qualifying one. Each non-null key of
//! `a` has exactly one row of `b`: the semi join selects the same groups as `a` (same input,
//! keys and `HAVING`), and `b` groups the rows of the same unfiltered table by that key once.
//! The order must use only `a`'s columns and include the key, so the top N is determined.
//! The key must be an integer, and the aggregates of both sides only counts of a column or
//! literal or sums of 0/1 indicators: they cannot fail, so skipping them for the groups outside
//! the top N cannot hide an error. There is no cost gate.

use std::sync::Arc;

use arrow::datatypes::DataType;
use datafusion::functions_aggregate::count::Count;
use datafusion::functions_aggregate::sum::Sum;
use datafusion::optimizer::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{NullEquality, Result, ScalarValue};
use datafusion_expr::{
    Aggregate, Expr, Join, JoinType, LogicalPlan, LogicalPlanBuilder, Operator, Sort, TableScan,
};

use crate::scalar_subquery_window::{base_relation, column_projection, same_scan, same_source};

/// The rewrite described in the module documentation.
#[derive(Debug)]
pub struct RankedGroupJoin;

impl OptimizerRule for RankedGroupJoin {
    fn name(&self) -> &str {
        "ranked_group_join"
    }
    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }
    fn rewrite(
        &self,
        plan: LogicalPlan,
        _: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        let LogicalPlan::Sort(sort) = &plan else {
            return Ok(Transformed::no(plan));
        };
        let Some(shape) = Shape::recognize(sort) else {
            return Ok(Transformed::no(plan));
        };
        let Ok(Some(replacement)) = shape.build(sort) else {
            return Ok(Transformed::no(plan));
        };
        let input = sort.input.as_ref().clone().transform_down(|node| {
            if matches!(&node,LogicalPlan::Join(j) if j==shape.join) {
                Ok(Transformed::new(
                    replacement.clone(),
                    true,
                    TreeNodeRecursion::Jump,
                ))
            } else {
                Ok(Transformed::no(node))
            }
        })?;
        Ok(Transformed::yes(LogicalPlan::Sort(Sort {
            input: Arc::new(input.data),
            ..sort.clone()
        })))
    }
}

fn index(plan: &LogicalPlan, expr: &Expr) -> Option<usize> {
    let Expr::Column(c) = expr else { return None };
    plan.schema().index_of_column(c).ok()
}

fn key_join(join: &Join, kind: JoinType) -> Option<(usize, usize)> {
    if join.join_type != kind
        || join.filter.is_some()
        || join.null_aware
        || join.null_equality != NullEquality::NullEqualsNothing
    {
        return None;
    }
    let [(lhs, rhs)] = join.on.as_slice() else {
        return None;
    };
    Some((index(&join.left, lhs)?, index(&join.right, rhs)?))
}

fn source_key<'a>(plan: &'a LogicalPlan, key: &Expr) -> Option<(&'a TableScan, usize)> {
    let (scan, cols) = base_relation(plan)?;
    if !scan.filters.is_empty() || scan.fetch.is_some() || scan.source.get_logical_plan().is_some()
    {
        return None;
    }
    let projected = *cols.get(index(plan, key)?)?;
    let physical = match &scan.projection {
        Some(p) => *p.get(projected)?,
        None => projected,
    };
    Some((scan, physical))
}

fn filtered_group(plan: &LogicalPlan, key: usize) -> Option<(&Aggregate, &Expr)> {
    let (LogicalPlan::Filter(f), cols) = column_projection(plan)? else {
        return None;
    };
    let LogicalPlan::Aggregate(a) = f.input.as_ref() else {
        return None;
    };
    (cols.get(key) == Some(&0) && a.group_expr.len() == 1).then_some((a, &f.predicate))
}

fn atom(expr: &Expr) -> bool {
    matches!(expr, Expr::Column(_) | Expr::Literal(..))
}

fn comparison(expr: &Expr) -> bool {
    matches!(expr, Expr::BinaryExpr(b) if matches!(b.op, Operator::Eq | Operator::NotEq | Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq) && atom(&b.left) && atom(&b.right))
}

fn indicator(expr: &Expr) -> bool {
    match expr {
        Expr::Literal(ScalarValue::Int32(Some(0 | 1)) | ScalarValue::Int64(Some(0 | 1)), _) => true,
        Expr::Cast(c) if c.field.data_type() == &DataType::Int64 => indicator(&c.expr),
        Expr::Case(c) => {
            c.expr.is_none()
                && c.when_then_expr
                    .iter()
                    .all(|(condition, value)| comparison(condition) && indicator(value))
                && c.else_expr.as_deref().is_none_or(indicator)
        }
        _ => false,
    }
}

// Ranking skips payload evaluations for otherwise qualifying groups. Restrict
// those expressions to exact counts or sums bounded by the group row count.
fn total_aggregate(mut expr: &Expr) -> bool {
    while let Expr::Alias(a) = expr {
        expr = &a.expr;
    }
    let Expr::AggregateFunction(f) = expr else {
        return false;
    };
    if f.params.filter.is_some()
        || f.params.null_treatment.is_some()
        || !f.params.order_by.is_empty()
    {
        return false;
    }
    let [arg] = f.params.args.as_slice() else {
        return false;
    };
    (f.func.inner().is::<Count>() && atom(arg)) || (f.func.inner().is::<Sum>() && indicator(arg))
}

struct Shape<'a> {
    join: &'a Join,
    flags: &'a Aggregate,
    rows: &'a Arc<LogicalPlan>,
    key: usize,
    flags_columns: Vec<usize>,
    order: Vec<datafusion_expr::expr::Sort>,
}

impl<'a> Shape<'a> {
    fn recognize(sort: &'a Sort) -> Option<Self> {
        sort.fetch?;
        let (LogicalPlan::Join(join), output) = column_projection(&sort.input)? else {
            return None;
        };
        let (key, right_key) = key_join(join, JoinType::Inner)?;
        let (ranked, having) = filtered_group(&join.left, key)?;
        let (LogicalPlan::Aggregate(flags), flags_columns) = column_projection(&join.right)? else {
            return None;
        };
        let [flag_key] = flags.group_expr.as_slice() else {
            return None;
        };
        if flags_columns.get(right_key) != Some(&0) {
            return None;
        }
        let LogicalPlan::Join(semi) = flags.input.as_ref() else {
            return None;
        };
        let (probe, build) = key_join(semi, JoinType::LeftSemi)?;
        if index(&semi.left, flag_key)? != probe {
            return None;
        }
        let (members, predicate) = filtered_group(&semi.right, build)?;
        if having != predicate
            || !comparison(having)
            || ranked.group_expr != members.group_expr
            || ranked.input != members.input
            || !members
                .aggr_expr
                .iter()
                .all(|e| ranked.aggr_expr.contains(e))
            || ranked
                .aggr_expr
                .iter()
                .chain(&flags.aggr_expr)
                .any(|expr| !total_aggregate(expr))
        {
            return None;
        }
        let (rank_scan, rank_key) = source_key(&ranked.input, &ranked.group_expr[0])?;
        if !rank_scan
            .source
            .schema()
            .field(rank_key)
            .data_type()
            .is_integer()
        {
            return None;
        }
        let (member_scan, _) = source_key(&members.input, &members.group_expr[0])?;
        if !same_scan(rank_scan, member_scan) {
            return None;
        }
        let (flag_scan, flag_key) = source_key(&semi.left, flag_key)?;
        if rank_key != flag_key
            || rank_scan.table_name != flag_scan.table_name
            || !same_source(rank_scan, flag_scan)
        {
            return None;
        }
        let cols = join.left.schema().columns();
        let mut ordered_key = false;
        let order = sort
            .expr
            .iter()
            .map(|s| {
                let i = *output.get(index(&sort.input, &s.expr)?)?;
                ordered_key |= i == key;
                Some(Expr::Column(cols.get(i)?.clone()).sort(s.asc, s.nulls_first))
            })
            .collect::<Option<Vec<_>>>()?;
        ordered_key.then_some(Self {
            join,
            flags,
            rows: &semi.left,
            key,
            flags_columns,
            order,
        })
    }
    fn build(&self, sort: &Sort) -> Result<Option<LogicalPlan>> {
        let left = self.join.left.schema().columns();
        let key = Expr::Column(left[self.key].clone());
        let ranked = LogicalPlanBuilder::from(Arc::clone(&self.join.left))
            .filter(key.clone().is_not_null())?
            .sort_with_limit(self.order.clone(), sort.fetch)?
            .build()?;
        let grouped = LogicalPlanBuilder::from(ranked)
            .join_on(
                self.rows.as_ref().clone(),
                JoinType::Inner,
                [key.clone().eq(self.flags.group_expr[0].clone())],
            )?
            .aggregate(
                left.iter().cloned().map(Expr::Column),
                self.flags.aggr_expr.clone(),
            )?
            .build()?;
        let cols = grouped.schema().columns();
        let mut projection = left.iter().cloned().map(Expr::Column).collect::<Vec<_>>();
        for (i, c) in self
            .flags_columns
            .iter()
            .zip(self.join.right.schema().columns())
        {
            let source = if *i == 0 {
                key.clone()
            } else {
                Expr::Column(cols[left.len() + i - 1].clone())
            };
            projection.push(source.alias_qualified(c.relation, c.name));
        }
        let result = LogicalPlanBuilder::from(grouped)
            .project(projection)?
            .build()?;
        if result.schema().iter().ne(self.join.schema.iter())
            || result.schema().metadata() != self.join.schema.metadata()
        {
            return Ok(None);
        }
        let LogicalPlan::Projection(mut projection) = result else {
            return Ok(None);
        };
        // Grouping the ranked columns adds functional dependencies. The replacement
        // projects the same join rows, so retain the original, weaker dependencies.
        projection.schema = Arc::clone(&self.join.schema);
        Ok(Some(LogicalPlan::Projection(projection)))
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::{ArrayRef, Int32Array, RecordBatch};
    use arrow::util::pretty::pretty_format_batches;
    use datafusion::datasource::{MemTable, provider_as_source};
    use datafusion::functions_aggregate::expr_fn::{count_distinct, sum};
    use datafusion::optimizer::OptimizerContext;
    use datafusion::prelude::SessionContext;
    use datafusion_expr::{TableSource, col, lit};

    use super::*;

    fn source() -> Result<Arc<dyn TableSource>> {
        let column = |values: Vec<Option<i32>>| Arc::new(Int32Array::from(values)) as ArrayRef;
        let batch = RecordBatch::try_from_iter([
            (
                "k",
                column(vec![
                    None,
                    None,
                    None,
                    Some(1),
                    Some(1),
                    Some(2),
                    Some(2),
                    Some(3),
                    Some(3),
                    Some(4),
                ]),
            ),
            (
                "v",
                column(vec![
                    Some(1),
                    Some(2),
                    Some(3),
                    Some(1),
                    Some(2),
                    Some(1),
                    Some(2),
                    Some(1),
                    Some(2),
                    None,
                ]),
            ),
            (
                "f",
                column(vec![
                    None,
                    None,
                    None,
                    None,
                    None,
                    Some(1),
                    Some(1),
                    Some(1),
                    Some(2),
                    None,
                ]),
            ),
        ])?;
        Ok(provider_as_source(Arc::new(MemTable::try_new(
            batch.schema(),
            vec![vec![batch]],
        )?)))
    }

    fn plan(
        rows: Arc<dyn TableSource>,
        flags: Arc<dyn TableSource>,
        qualify: i64,
        filter_flags: bool,
        order: &[&str],
    ) -> Result<LogicalPlan> {
        let groups = LogicalPlanBuilder::scan("data", rows, None)?
            .aggregate([col("k")], [count_distinct(col("v")).alias("n")])?
            .build()?;
        let ranked = LogicalPlanBuilder::from(groups.clone())
            .filter(col("n").gt_eq(lit(2i64)))?
            .alias("a")?;
        let members = LogicalPlanBuilder::from(groups)
            .filter(col("n").gt_eq(lit(qualify)))?
            .project([col("k")])?
            .alias("m")?;
        let mut raw = LogicalPlanBuilder::scan("data", flags, None)?.alias("h")?;
        if filter_flags {
            raw = raw.filter(col("h.f").is_not_null())?;
        }
        let flags = raw
            .join(
                members.build()?,
                JoinType::LeftSemi,
                (vec!["h.k"], vec!["m.k"]),
                None,
            )?
            .aggregate([col("h.k")], [count_distinct(col("h.f")).alias("nf")])?
            .alias("b")?;
        ranked
            .join(
                flags.build()?,
                JoinType::Inner,
                (vec!["a.k"], vec!["b.k"]),
                None,
            )?
            .project([col("a.k"), col("a.n"), col("b.nf")])?
            .sort_with_limit(
                order
                    .iter()
                    .map(|c| col(*c).sort(*c == "a.k", true))
                    .collect::<Vec<_>>(),
                Some(2),
            )?
            .build()
    }

    #[test]
    fn skipped_aggregates_cannot_fail_for_excluded_groups() -> Result<()> {
        let bit = datafusion_expr::when(col("f").eq(lit(0)), lit(1)).otherwise(lit(0))?;
        assert!(total_aggregate(&sum(datafusion_expr::cast(
            bit,
            DataType::Int64
        ))));
        assert!(!total_aggregate(&sum(col("v"))));
        assert!(!total_aggregate(&count_distinct(lit(10) / col("v"))));
        Ok(())
    }

    #[tokio::test]
    async fn nullable_keys_membership_and_ties() -> Result<()> {
        let data = source()?;
        let ctx = SessionContext::new();
        for (same, threshold, filtered, order, expected) in [
            (true, 2, false, vec!["a.n", "a.k"], true),
            (true, 3, false, vec!["a.n", "a.k"], false),
            (true, 2, false, vec!["a.n"], false),
            (true, 2, false, vec!["b.nf", "a.k"], false),
            (false, 2, false, vec!["a.n", "a.k"], false),
            (true, 2, true, vec!["a.n", "a.k"], false),
        ] {
            let flags = if same { Arc::clone(&data) } else { source()? };
            let original = plan(Arc::clone(&data), flags, threshold, filtered, &order)?;
            let result = RankedGroupJoin.rewrite(original.clone(), &OptimizerContext::new())?;
            assert_eq!(
                result.transformed,
                expected,
                "{}",
                original.display_indent()
            );
            if expected {
                let before = ctx.execute_logical_plan(original).await?.collect().await?;
                let after = ctx
                    .execute_logical_plan(result.data)
                    .await?
                    .collect()
                    .await?;
                assert_eq!(
                    pretty_format_batches(&before)?.to_string(),
                    pretty_format_batches(&after)?.to_string()
                );
            }
        }
        Ok(())
    }
}
