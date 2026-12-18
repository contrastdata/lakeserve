//! Factor a disjunction in the filter of an inner join, before filter pushdown.
//!
//! For example, given (d.kind = 'a' AND d.active = 1 AND f.x BETWEEN 1 AND 5)
//! OR (d.kind = 'b' AND d.active = 2 AND f.x BETWEEN 4 AND 8), push the two
//! alternatives on d into its input and test the range with CASE d.kind at
//! the join. Distinct tags mean the surviving tag already proves the other
//! predicates of its arm. Only the tag needs to travel through the join.
//! If f already has an independent equality filter, leave the range test
//! to the join. Otherwise keep the union as one scan interval. Disjoint
//! ranges retain their original pushdown in either case.

use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use datafusion_common::tree_node::Transformed;
use datafusion_common::{Column, DFSchema, ExprSchema, Result, ScalarValue};
use datafusion_expr::expr::Case;
use datafusion_expr::utils::{conjunction, disjunction, split_binary, split_conjunction};
use datafusion_expr::{Expr, JoinType, LogicalPlan, Operator, lit};

use crate::scalar_subquery_window::base_relation;

#[derive(Debug)]
pub(super) struct FactorJoinRanges;

impl OptimizerRule for FactorJoinRanges {
    fn name(&self) -> &str {
        "factor_join_ranges"
    }
    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        if let LogicalPlan::Filter(filter) = &plan
            && let LogicalPlan::Join(join) = filter.input.as_ref()
            && join.join_type == JoinType::Inner
            && !join.on.is_empty()
        {
            let left = join.left.schema();
            let right = join.right.schema();
            let mut terms = split_conjunction(&filter.predicate);
            for (i, term) in terms.iter().enumerate() {
                if !matches!(term, Expr::BinaryExpr(b) if b.op == Operator::Or) {
                    continue;
                }
                if let Some(predicate) =
                    factor(term, left, right, &terms).or_else(|| factor(term, right, left, &terms))
                {
                    // The benefit comes from reading fewer columns into a binary
                    // join. Do not change which predicates can move through
                    // another join, or the estimates used to reorder it.
                    if base_relation(&join.left).is_none() || base_relation(&join.right).is_none() {
                        return Ok(Transformed::no(plan));
                    }
                    terms[i] = &predicate;
                    if let Some(predicate) = conjunction(terms.into_iter().cloned()) {
                        let mut filter = filter.clone();
                        filter.predicate = predicate;
                        return Ok(Transformed::yes(LogicalPlan::Filter(filter)));
                    }
                    break;
                }
            }
        }
        Ok(Transformed::no(plan))
    }
}

fn comparison(expr: &Expr) -> Option<(&Column, Operator, &ScalarValue)> {
    let Expr::BinaryExpr(b) = expr else {
        return None;
    };
    let (Expr::Column(col), Expr::Literal(value, _)) = (&*b.left, &*b.right) else {
        return None;
    };
    (!value.is_null()
        && matches!(
            b.op,
            Operator::Eq | Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq
        ))
    .then_some((col, b.op, value))
}

/// Each arm must have one tag, other simple tests on the same input, and a
/// closed range on the opposite input. No expressions that may fail or vary
/// between evaluations can be moved across the join.
struct Arm<'a> {
    tag: &'a Column,
    value: &'a ScalarValue,
    local: Expr,
    key: &'a Column,
    low: &'a ScalarValue,
    high: &'a ScalarValue,
    range: Expr,
}

fn arm<'a>(expr: &'a Expr, tags: &DFSchema, ranges: &DFSchema) -> Option<Arm<'a>> {
    let mut local = vec![];
    let mut bounds = vec![];
    let mut tag = None;
    for term in split_conjunction(expr) {
        if let Expr::InList(list) = term
            && let Expr::Column(c) = &*list.expr
            && tags.has_column(c)
            && list.list.iter().all(|e| matches!(e, Expr::Literal(..)))
        {
            local.push(term.clone());
            continue;
        }
        let (col, op, value) = comparison(term)?;
        if tags.has_column(col) {
            if op == Operator::Eq
                && tag.is_none()
                && (value.data_type().is_integer()
                    || matches!(
                        value,
                        ScalarValue::Utf8(_) | ScalarValue::LargeUtf8(_) | ScalarValue::Utf8View(_)
                    ))
                && tags.data_type(col).ok()? == &value.data_type()
            {
                tag = Some((col, value));
            }
            local.push(term.clone());
        } else {
            bounds.push(term);
        }
    }
    let (tag, value) = tag?;
    let [a, b] = bounds.as_slice() else {
        return None;
    };
    let (key, Operator::GtEq, low) = comparison(a)? else {
        return None;
    };
    let (other, Operator::LtEq, high) = comparison(b)? else {
        return None;
    };
    let ty = ranges.data_type(key).ok()?;
    if key != other
        || !matches!(ty, arrow::datatypes::DataType::Decimal128(..)) && !ty.is_integer()
        || ty != &low.data_type()
        || ty != &high.data_type()
        || low > high
        || local.len() < 2
    {
        return None;
    }
    Some(Arm {
        tag,
        value,
        local: conjunction(local)?,
        key,
        low,
        high,
        range: (*a).clone().and((*b).clone()),
    })
}

fn factor(expr: &Expr, tags: &DFSchema, ranges: &DFSchema, filters: &[&Expr]) -> Option<Expr> {
    let mut arms = split_binary(expr, Operator::Or)
        .into_iter()
        .map(|e| arm(e, tags, ranges))
        .collect::<Option<Vec<_>>>()?;
    let first = arms.first()?;
    let key = first.key;
    let tag = first.tag;
    let mut seen = std::collections::HashSet::new();
    let mut branches = Vec::with_capacity(arms.len());
    for arm in &arms {
        if arm.key != key || arm.tag != tag || !seen.insert(arm.value) {
            return None;
        }
        branches.push((
            Box::new(lit(arm.value.clone())),
            Box::new(arm.range.clone()),
        ));
    }
    // Preserve every gap. Leave a disjoint union to ordinary pushdown.
    arms.sort_by(|a, b| {
        a.low
            .partial_cmp(b.low)
            .unwrap_or(std::cmp::Ordering::Equal)
    });
    let low = arms.first()?.low;
    let mut high = arms.first()?.high;
    for interval in &arms[1..] {
        if interval.low > high {
            return None;
        }
        if interval.high > high {
            high = interval.high;
        }
    }
    let col = Expr::Column(key.clone());
    let range = col
        .clone()
        .gt_eq(lit(low.clone()))
        .and(col.lt_eq(lit(high.clone())));
    let local = disjunction(arms.into_iter().map(|a| a.local))?;
    let choose = Expr::Case(Case::new(
        Some(Box::new(Expr::Column(tag.clone()))),
        branches,
        None,
    ));
    // With a separate equality on the range input the scan already filters
    // rows, and the join needs this column anyway. Testing the broad union
    // while decoding can make the reader decode and cache the column twice.
    let filtered = filters.iter().any(|term| {
        matches!(comparison(term), Some((col, Operator::Eq, _))
            if col != key && ranges.has_column(col))
    });
    let prefilter = if filtered { local } else { local.and(range) };
    Some(prefilter.and(choose))
}
