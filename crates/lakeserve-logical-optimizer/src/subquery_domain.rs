//! Subqueries in the expressions of a query that the rules before leave correlated, or read
//! otherwise than they are written.

use std::sync::Arc;

use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use datafusion_common::alias::AliasGenerator;
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{Column, Result, ScalarValue, not_impl_err};
use datafusion_expr::expr::{Exists, InSubquery};
use datafusion_expr::expr_rewriter::NamePreserver;
use datafusion_expr::logical_plan::{FetchType, SkipType, Subquery};
use datafusion_expr::utils::{conjunction, split_conjunction_owned};
use datafusion_expr::{
    Aggregate, Expr, JoinType, LogicalPlan, LogicalPlanBuilder, Projection, SubqueryAlias, lit,
};

use crate::lateral_domain::{
    EvaluatedForRows, evaluate_for_outer_rows, has_inequality, is_correlated, same_values,
};

/// Evaluates a subquery once for all distinct values of the columns that it refers to, as
/// [`DecorrelateLateralDomain`](crate::lateral_domain::DecorrelateLateralDomain) does that of a
/// lateral join, and joins the rows of each value with the outer rows that have it:
/// - a condition `[NOT] EXISTS` or `[NOT] IN` keeps the outer rows with a row or without one,
/// - such a predicate elsewhere marks them,
/// - and a scalar subquery gives them the value of the only row.
#[derive(Debug)]
pub enum DecorrelateSubqueryDomain {
    /// The subqueries that DataFusion's rules rewrite to others. This has to run before them.
    Misread,
    /// The subqueries that DataFusion's rules leave correlated. This has to run after them.
    Remaining,
}

impl OptimizerRule for DecorrelateSubqueryDomain {
    fn name(&self) -> &str {
        match self {
            Self::Misread => "decorrelate_misread_subquery_domain",
            Self::Remaining => "decorrelate_subquery_domain",
        }
    }

    // The subqueries within one go first, so that it refers to the rows of its own query only by
    // the time that it is rewritten.
    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        let input = match &plan {
            LogicalPlan::Projection(projection) => &projection.input,
            LogicalPlan::Filter(filter) => &filter.input,
            _ => return Ok(Transformed::no(plan)),
        };
        let mut found = false;
        for expr in plan.expressions() {
            found |= expr.exists(|expr| self.is_for_this(expr, input))?;
        }
        if !found {
            return Ok(Transformed::no(plan));
        }
        let mut rows = OuterRows {
            rule: self,
            input: input.as_ref().clone(),
            joined: input.as_ref().clone(),
            names: config.alias_generator(),
        };
        let columns = input.schema().columns().into_iter().map(Expr::Column);
        let plan = match plan {
            LogicalPlan::Filter(filter) => {
                let mut others = vec![];
                for condition in split_conjunction_owned(filter.predicate) {
                    if !rows.keep(&condition)? {
                        others.push(rows.replace(condition)?);
                    }
                }
                let kept = LogicalPlanBuilder::from(rows.joined);
                match conjunction(others) {
                    Some(predicate) => kept.filter(predicate)?,
                    None => kept,
                }
                .project(columns)?
                .build()?
            }
            LogicalPlan::Projection(projection) => {
                let names = NamePreserver::new_for_projection();
                let expressions = projection
                    .expr
                    .into_iter()
                    .map(|expr| {
                        let name = names.save(&expr);
                        Ok(name.restore(rows.replace(expr)?))
                    })
                    .collect::<Result<Vec<_>>>()?;
                let plan = Projection::try_new(expressions, Arc::new(rows.joined))?;
                LogicalPlan::Projection(plan)
            }
            plan => return Ok(Transformed::no(plan)),
        };
        Ok(Transformed::yes(plan))
    }
}

impl DecorrelateSubqueryDomain {
    /// Whether `expr` is a subquery for this rule that refers to the rows of `input`.
    fn is_for_this(&self, expr: &Expr, input: &LogicalPlan) -> Result<bool> {
        type IsMisread = fn(&LogicalPlan) -> Result<bool>;
        let (subquery, is_misread): (&Subquery, IsMisread) = match expr {
            Expr::Exists(Exists { subquery, .. }) => (subquery, is_misread_exists),
            Expr::InSubquery(InSubquery { subquery, .. }) => (subquery, is_misread_predicate),
            Expr::ScalarSubquery(subquery) => (subquery, is_misread_scalar),
            _ => return Ok(false),
        };
        let refers_to_input = subquery
            .subquery
            .all_out_ref_exprs()
            .iter()
            .any(|reference| {
                matches!(reference, Expr::OuterReferenceColumn(_, column)
                if input.schema().has_column(column))
            });
        Ok(refers_to_input
            && match self {
                Self::Misread => is_misread(&subquery.subquery)?,
                Self::Remaining => true,
            })
    }
}

/// Whether the rule for predicates would move a condition on the outer rows out of an operator in
/// which it selects other rows than above it. It would fail for some of them.
fn is_misread_predicate(subquery: &LogicalPlan) -> Result<bool> {
    subquery.exists(|plan| {
        Ok(match plan {
            LogicalPlan::Limit(_)
            | LogicalPlan::Window(_)
            | LogicalPlan::Union(_)
            | LogicalPlan::Unnest(_)
            | LogicalPlan::Extension(_) => is_correlated(plan)?,
            LogicalPlan::Sort(sort) => sort.fetch.is_some() && is_correlated(&sort.input)?,
            LogicalPlan::Join(join) => join.join_type != JoinType::Inner && is_correlated(plan)?,
            LogicalPlan::Aggregate(aggregate) => {
                is_correlated(&aggregate.input)?
                    && (aggregate.group_expr.is_empty()
                        || !aggregate.aggr_expr.is_empty() && has_inequality(&aggregate.input)?)
            }
            _ => false,
        })
    })
}

/// [`is_misread_predicate`] for `EXISTS`, where the first rows are as good as all.
fn is_misread_exists(subquery: &LogicalPlan) -> Result<bool> {
    let mut root = subquery;
    while let LogicalPlan::Projection(Projection { input, .. })
    | LogicalPlan::SubqueryAlias(SubqueryAlias { input, .. }) = root
    {
        root = input;
    }
    if let LogicalPlan::Limit(limit) = root
        && matches!(limit.get_skip_type()?, SkipType::Literal(0))
        && matches!(limit.get_fetch_type()?, FetchType::Literal(Some(1..)))
    {
        return is_misread_predicate(&limit.input);
    }
    is_misread_predicate(subquery)
}

/// Whether the rules for scalar subqueries would aggregate the rows of one aggregate with those of
/// other outer rows.
fn is_misread_scalar(subquery: &LogicalPlan) -> Result<bool> {
    let is_aggregate_of_outer_rows = |plan: &LogicalPlan| match plan {
        LogicalPlan::Aggregate(Aggregate { input, .. }) => is_correlated(input),
        _ => Ok(false),
    };
    subquery.exists(|plan| match plan {
        LogicalPlan::Aggregate(aggregate) => aggregate.input.exists(is_aggregate_of_outer_rows),
        _ => Ok(false),
    })
}

/// The rows of a query, with the results of its subqueries beside them.
struct OuterRows<'a> {
    rule: &'a DecorrelateSubqueryDomain,
    input: LogicalPlan,
    joined: LogicalPlan,
    names: &'a Arc<AliasGenerator>,
}

/// A subquery evaluated for each value of the outer columns that it refers to.
struct Evaluated {
    plan: LogicalPlan,
    /// The column of the subquery, if it is read.
    value: Option<Column>,
    /// That an outer row has the value for which a row of the subquery was evaluated.
    is_own: Vec<Expr>,
}

impl OuterRows<'_> {
    /// Keeps the rows for which `condition` is true, if it is a subquery predicate for the rule.
    fn keep(&mut self, condition: &Expr) -> Result<bool> {
        let (predicate, is_negated) = match condition {
            Expr::Not(predicate) => (predicate.as_ref(), true),
            predicate => (predicate, false),
        };
        if !self.rule.is_for_this(predicate, &self.input)? {
            return Ok(false);
        }
        let (rows, on, negated) = match predicate {
            Expr::Exists(exists) => {
                let rows = self.evaluate(&exists.subquery, false)?;
                (rows, None, exists.negated)
            }
            Expr::InSubquery(predicate) => {
                let expr = self.replace(predicate.expr.as_ref().clone())?;
                let rows = self.evaluate(&predicate.subquery, true)?;
                let Some(value) = rows.value.clone() else {
                    return Ok(false);
                };
                let is_equal = expr.eq(Expr::Column(value));
                (rows, Some(is_equal), predicate.negated)
            }
            _ => return Ok(false),
        };
        let (join_type, on) = if negated == is_negated {
            (JoinType::LeftSemi, on)
        } else {
            // A row for which the comparison is NULL is not without one that is equal.
            (JoinType::LeftAnti, on.map(Expr::is_not_false))
        };
        self.join(rows.plan, join_type, rows.is_own.into_iter().chain(on))?;
        Ok(true)
    }

    /// `expr` with columns that have the results in place of its subqueries.
    fn replace(&mut self, expr: Expr) -> Result<Expr> {
        expr.transform_down(|expr| {
            if !self.rule.is_for_this(&expr, &self.input)? {
                return Ok(Transformed::no(expr));
            }
            let expr = match expr {
                Expr::ScalarSubquery(subquery) => self.value(&subquery)?,
                Expr::Exists(Exists { subquery, negated }) => {
                    let rows = self.evaluate(&subquery, false)?;
                    let exists = self.mark(rows, None)?;
                    if negated { !exists } else { exists }
                }
                Expr::InSubquery(InSubquery {
                    expr,
                    subquery,
                    negated,
                }) => {
                    let expr = self.replace(*expr)?;
                    let rows = self.evaluate(&subquery, true)?;
                    let is_equal = rows.value.clone().map(|value| expr.eq(Expr::Column(value)));
                    // As in Spark, neither predicate is NULL: both are false for a row for which the
                    // comparison is NULL.
                    if negated {
                        !self.mark(rows, is_equal.map(Expr::is_not_false))?
                    } else {
                        self.mark(rows, is_equal)?
                    }
                }
                expr => return Ok(Transformed::no(expr)),
            };
            Ok(Transformed::new(expr, true, TreeNodeRecursion::Jump))
        })
        .map(|expr| expr.data)
    }

    /// The value of a scalar subquery, which has one row at most for each outer row.
    fn value(&mut self, subquery: &Subquery) -> Result<Expr> {
        let rows = self.evaluate(subquery, true)?;
        let value = rows.value.map(Expr::Column);
        self.join(rows.plan, JoinType::Left, rows.is_own)?;
        Ok(value.unwrap_or_else(|| lit(ScalarValue::Null)))
    }

    /// Whether there is a row of `rows`, one for which `on` is true if that is given.
    fn mark(&mut self, rows: Evaluated, on: Option<Expr>) -> Result<Expr> {
        let alias = self.names.next("__lakeserve_subquery");
        let mark = Expr::Column(Column::new(Some(alias.as_str()), "mark"));
        let rename = |expr: Expr| {
            expr.transform_up(|expr| {
                Ok(match expr {
                    Expr::Column(column) if rows.plan.schema().has_column(&column) => {
                        let column = Column::new(Some(alias.as_str()), column.name);
                        Transformed::yes(Expr::Column(column))
                    }
                    expr => Transformed::no(expr),
                })
            })
            .map(|expr| expr.data)
        };
        let on = (rows.is_own.iter().cloned().chain(on))
            .map(rename)
            .collect::<Result<Vec<_>>>()?;
        let plan = LogicalPlanBuilder::from(rows.plan.clone())
            .alias(alias.as_str())?
            .build()?;
        self.join(plan, JoinType::LeftMark, on)?;
        Ok(mark)
    }

    fn join(
        &mut self,
        rows: LogicalPlan,
        join_type: JoinType,
        on: impl IntoIterator<Item = Expr>,
    ) -> Result<()> {
        self.joined = LogicalPlanBuilder::from(self.joined.clone())
            .join_on(rows, join_type, on)?
            .build()?;
        Ok(())
    }

    fn evaluate(&self, subquery: &Subquery, reads_value: bool) -> Result<Evaluated> {
        let evaluated = evaluate_for_outer_rows(&self.input, &subquery.subquery, self.names)?;
        let Some(EvaluatedForRows { plan, outer, keys }) = evaluated else {
            return not_impl_err!(
                "a correlated subquery with an operator that cannot be evaluated for all outer \
                 rows: {}",
                subquery.subquery.display_indent()
            );
        };
        // Names of their own keep the columns apart from those of the outer rows.
        let value = (reads_value.then(|| subquery.subquery.schema().columns().into_iter().next()))
            .flatten()
            .map(|column| {
                let name = self.names.next("__lakeserve_subquery");
                (Expr::Column(column).alias(&name), name)
            });
        let (value, name) = value.unzip();
        let columns = value
            .into_iter()
            .chain(keys.iter().cloned().map(Expr::Column));
        let plan = LogicalPlanBuilder::from(plan).project(columns)?.build()?;
        Ok(Evaluated {
            plan,
            value: name.map(Column::new_unqualified),
            is_own: same_values(&outer, &keys).collect(),
        })
    }
}
