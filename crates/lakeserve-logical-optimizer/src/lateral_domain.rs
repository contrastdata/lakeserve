//! Lateral joins whose subquery the rules before leave correlated, as those with an aggregate,
//! a `LIMIT` or a window over rows that a condition other than an equality selects.

use std::sync::Arc;

use datafusion::functions_window::row_number::row_number_udwf;
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use datafusion_common::alias::AliasGenerator;
use datafusion_common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion_common::{Column, NullEquality, Result, not_impl_err};
use datafusion_expr::expr::{Sort, WindowFunction, WindowFunctionParams};
use datafusion_expr::expr_rewriter::NamePreserver;
use datafusion_expr::logical_plan::{Distinct, FetchType, Join, SkipType, Subquery, Union};
use datafusion_expr::utils::{conjunction, split_conjunction};
use datafusion_expr::{
    Aggregate, BinaryExpr, Expr, ExprSchemable, Filter, JoinType, LogicalPlan, LogicalPlanBuilder,
    Operator, Projection, WindowFrame, WindowFunctionDefinition, binary_expr, lit, when,
};
use lakeserve_logical_plan::sort::RequiredSortNode;

use crate::correlated_limit::extract_ordering;

/// Evaluates the subquery of a lateral join once for all distinct values of the columns that it
/// refers to, and joins the rows of each value with the rows that have it.
///
/// The distinct values are joined to the subquery's input beneath the lowest reference to them.
/// Every operator above then works on the rows of each value by itself: an aggregate or a window
/// groups by the value too, and a `LIMIT` counts the rows of each.
#[derive(Debug)]
pub enum DecorrelateLateralDomain {
    /// The subqueries that DataFusion's rule rewrites to others, which return other rows. This
    /// has to run before it.
    Misread,
    /// The subqueries that DataFusion's rule leaves correlated. This has to run after it.
    Remaining,
}

impl OptimizerRule for DecorrelateLateralDomain {
    fn name(&self) -> &str {
        match self {
            Self::Misread => "decorrelate_misread_lateral_domain",
            Self::Remaining => "decorrelate_lateral_domain",
        }
    }

    // The lateral joins within a subquery go first, so that it refers to the outer rows of its own
    // join only by the time that it is rewritten.
    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        let LogicalPlan::Join(join) = &plan else {
            return Ok(Transformed::no(plan));
        };
        if !matches!(join.join_type, JoinType::Inner | JoinType::Left) {
            return Ok(Transformed::no(plan));
        }
        if matches!(self, Self::Misread) && !is_misread(&join.right)? {
            return Ok(Transformed::no(plan));
        }
        let names = config.alias_generator();
        let evaluated = evaluate_for_outer_rows(&join.left, &join.right, names)?;
        let Some(EvaluatedForRows {
            plan: right,
            outer,
            keys,
        }) = evaluated
        else {
            return Ok(Transformed::no(plan));
        };
        let on = same_values(&outer, &keys)
            .chain(join.on.iter().map(|(l, r)| l.clone().eq(r.clone())))
            .chain(join.filter.clone());
        let output = join.schema.columns().into_iter().map(Expr::Column);
        LogicalPlanBuilder::from(Arc::clone(&join.left))
            .join_on(right, join.join_type, on)?
            .project(output)?
            .build()
            .map(Transformed::yes)
    }
}

/// A subquery evaluated for each distinct value of the outer columns that it refers to.
pub(crate) struct EvaluatedForRows {
    pub(crate) plan: LogicalPlan,
    /// The outer columns.
    pub(crate) outer: Vec<Column>,
    /// The columns of `plan`, beside the subquery's own, that have the values of `outer`.
    pub(crate) keys: Vec<Column>,
}

/// `subquery` evaluated for each distinct value of the columns of `rows` that it refers to. None if it
/// refers to no column of `rows`, or has an operator that cannot be divided between the values.
pub(crate) fn evaluate_for_outer_rows(
    rows: &LogicalPlan,
    subquery: &LogicalPlan,
    names: &Arc<AliasGenerator>,
) -> Result<Option<EvaluatedForRows>> {
    let mut outer: Vec<Column> = vec![];
    visit_outer_references(subquery, &mut |column| {
        if rows.schema().has_column(column) && !outer.contains(column) {
            outer.push(column.clone());
        }
    })?;
    if outer.is_empty() {
        return Ok(None);
    }
    // The outer rows are read twice, and have to be the same both times.
    if rows.exists(|node| Ok(node.expressions().iter().any(Expr::is_volatile)))? {
        return not_impl_err!(
            "a correlated subquery beside a relation with a function such as rand()"
        );
    }
    let values = LogicalPlanBuilder::from(rows.clone())
        .project(outer.iter().cloned().map(Expr::Column))?
        .distinct()?
        .build()?;
    let domain = Domain {
        values,
        outer,
        names,
    };
    let joined = domain.join(subquery)?;
    Ok(joined.map(|(plan, keys)| EvaluatedForRows {
        plan,
        outer: domain.outer,
        keys,
    }))
}

/// Whether `DecorrelateLateralJoin` rewrites `subquery` to one with other rows. It moves the
/// correlated conditions up to the join, and so
/// - groups by the columns that they compare, which makes duplicates of the rows of a `DISTINCT`
///   when more than one value satisfies them, as for `u.v <= t.a`;
/// - has no row for an aggregate over no rows, which it adds only after the join: a `HAVING`, a
///   join or another aggregate above it misses the row.
fn is_misread(subquery: &LogicalPlan) -> Result<bool> {
    let mut above = subquery;
    // These have a row for each row of their input.
    while let LogicalPlan::Subquery(_)
    | LogicalPlan::SubqueryAlias(_)
    | LogicalPlan::Projection(_)
    | LogicalPlan::Sort(_) = above
    {
        above = above.inputs()[0];
    }
    let last = above;
    subquery.exists(|plan| match plan {
        LogicalPlan::Distinct(_) => has_inequality(plan),
        LogicalPlan::Aggregate(aggregate) if aggregate.group_expr.is_empty() => {
            Ok(!std::ptr::eq(plan, last) && is_correlated(&aggregate.input)?)
        }
        LogicalPlan::Aggregate(aggregate) if aggregate.aggr_expr.is_empty() => has_inequality(plan),
        _ => Ok(false),
    })
}

/// Whether `plan` refers to the columns of a query around it.
pub(crate) fn is_correlated(plan: &LogicalPlan) -> Result<bool> {
    let mut found = false;
    visit_outer_references(plan, &mut |_| found = true)?;
    Ok(found)
}

/// Whether a condition within `plan` lets a column have more than one value for an outer row.
pub(crate) fn has_inequality(plan: &LogicalPlan) -> Result<bool> {
    plan.exists(|plan| {
        let LogicalPlan::Filter(filter) = plan else {
            return Ok(false);
        };
        Ok(split_conjunction(&filter.predicate)
            .into_iter()
            .any(|expr| expr.contains_outer() && !is_equality_of_column(expr)))
    })
}

fn is_equality_of_column(expr: &Expr) -> bool {
    let Expr::BinaryExpr(BinaryExpr { left, op, right }) = expr else {
        return false;
    };
    let is_column_and_outer = |column: &Expr, outer: &Expr| {
        matches!(column, Expr::Column(_)) && outer.column_refs().is_empty()
    };
    matches!(op, Operator::Eq | Operator::IsNotDistinctFrom)
        && (is_column_and_outer(left, right) || is_column_and_outer(right, left))
}

/// The distinct values of the outer columns that a lateral subquery refers to.
struct Domain<'a> {
    values: LogicalPlan,
    outer: Vec<Column>,
    names: &'a Arc<AliasGenerator>,
}

/// A plan that returns the columns of another for each value of a domain, possibly with others
/// beside them, and the columns that have the value.
type Joined = Option<(LogicalPlan, Vec<Column>)>;

impl Domain<'_> {
    /// `plan` evaluated for each value of the domain, or none if it has an operator that this rule
    /// cannot divide between the values.
    fn join(&self, plan: &LogicalPlan) -> Result<Joined> {
        if !self.is_referred_to(plan)? {
            let (values, keys) = self.values()?;
            let plan = LogicalPlanBuilder::from(plan.clone())
                .cross_join(values)?
                .build()?;
            return Ok(Some((plan, keys)));
        }
        match plan {
            LogicalPlan::Subquery(subquery) => self.join(&subquery.subquery),
            LogicalPlan::SubqueryAlias(alias) => {
                let Some((input, keys)) = self.join(&alias.input)? else {
                    return Ok(None);
                };
                let columns = alias.input.schema().columns();
                let columns =
                    (columns.into_iter().zip(alias.schema.columns())).map(|(column, output)| {
                        Expr::Column(column).alias_qualified(output.relation, output.name)
                    });
                project(input, columns, keys)
            }
            LogicalPlan::Projection(projection) => {
                let Some((input, keys)) = self.join(&projection.input)? else {
                    return Ok(None);
                };
                let expressions = self.bind_all(plan, &projection.expr, &keys)?;
                project(input, expressions, keys)
            }
            LogicalPlan::Filter(filter) => {
                let Some((input, keys)) = self.join(&filter.input)? else {
                    return Ok(None);
                };
                let predicate = self.bind(filter.predicate.clone(), &keys)?;
                let plan = LogicalPlan::Filter(Filter::try_new(predicate, Arc::new(input))?);
                Ok(Some((plan, keys)))
            }
            LogicalPlan::Aggregate(aggregate) => self.join_aggregate(plan, aggregate),
            LogicalPlan::Join(join) => self.join_join(join),
            LogicalPlan::Union(union) => self.join_union(union),
            LogicalPlan::Distinct(Distinct::All(input)) => {
                let columns = input.schema().columns().into_iter().map(Expr::Column);
                let Some((input, keys)) = self.join(input)? else {
                    return Ok(None);
                };
                let Some((input, keys)) = project(input, columns, keys)? else {
                    return Ok(None);
                };
                let plan = LogicalPlanBuilder::from(input).distinct()?.build()?;
                Ok(Some((plan, keys)))
            }
            // The rows of a relation have no order, unless a `LIMIT` takes the first of them.
            LogicalPlan::Sort(sort) if sort.fetch.is_none() => self.join(&sort.input),
            LogicalPlan::Sort(sort) => {
                self.join_limit(sort.input.as_ref(), Some(sort.expr.clone()), 0, sort.fetch)
            }
            LogicalPlan::Extension(extension) => {
                let node = extension.node.as_any().downcast_ref::<RequiredSortNode>();
                match (node, extension.node.inputs().as_slice()) {
                    (Some(sort), [input]) if sort.fetch().is_none() => self.join(input),
                    (Some(sort), [input]) if !sort.preserve_partitioning() => {
                        self.join_limit(input, Some(sort.sort_expr().to_vec()), 0, sort.fetch())
                    }
                    _ => Ok(None),
                }
            }
            LogicalPlan::Limit(limit) => {
                let (SkipType::Literal(skip), FetchType::Literal(fetch)) =
                    (limit.get_skip_type()?, limit.get_fetch_type()?)
                else {
                    return Ok(None);
                };
                let (input, order) = extract_ordering(limit.input.as_ref().clone(), skip, fetch)?;
                self.join_limit(&input, order, skip, fetch)
            }
            LogicalPlan::Window(window) => {
                let Some((input, keys)) = self.join(&window.input)? else {
                    return Ok(None);
                };
                let names = NamePreserver::new_for_projection();
                let expressions = window
                    .window_expr
                    .iter()
                    .map(|expr| {
                        let name = names.save(expr);
                        let expr = self.bind(expr.clone(), &keys)?;
                        let expr = expr.transform_down(|expr| match expr {
                            Expr::WindowFunction(mut function) => {
                                let keys = keys.iter().cloned().map(Expr::Column);
                                function.params.partition_by.extend(keys);
                                let expr = Expr::WindowFunction(function);
                                Ok(Transformed::new(expr, true, TreeNodeRecursion::Jump))
                            }
                            _ => Ok(Transformed::no(expr)),
                        });
                        Ok(name.restore(expr.data()?))
                    })
                    .collect::<Result<Vec<_>>>()?;
                let plan = LogicalPlanBuilder::from(input)
                    .window(expressions)?
                    .build()?;
                Ok(Some((plan, keys)))
            }
            LogicalPlan::Unnest(unnest) => {
                let Some((input, keys)) = self.join(&unnest.input)? else {
                    return Ok(None);
                };
                let columns = unnest.exec_columns.clone();
                let plan = LogicalPlanBuilder::from(input)
                    .unnest_columns_with_options(columns, unnest.options.clone())?
                    .build()?;
                Ok(Some((plan, keys)))
            }
            _ => Ok(None),
        }
    }

    /// The values of the domain, in columns with names of their own.
    fn values(&self) -> Result<(LogicalPlan, Vec<Column>)> {
        let keys: Vec<_> = (self.outer.iter())
            .map(|_| Column::new_unqualified(self.names.next("__lakeserve_domain")))
            .collect();
        let columns = (self.outer.iter().zip(&keys))
            .map(|(outer, key)| Expr::Column(outer.clone()).alias(&key.name));
        let plan = LogicalPlanBuilder::from(self.values.clone())
            .project(columns)?
            .build()?;
        Ok((plan, keys))
    }

    fn join_aggregate(&self, plan: &LogicalPlan, aggregate: &Aggregate) -> Result<Joined> {
        // The empty set of `GROUPING SETS` has a row for a value without rows, as no grouping has.
        if (aggregate.group_expr.iter()).any(|expr| matches!(expr, Expr::GroupingSet(_))) {
            return Ok(None);
        }
        let Some((input, keys)) = self.join(&aggregate.input)? else {
            return Ok(None);
        };
        let mut groups = self.bind_all(plan, &aggregate.group_expr, &keys)?;
        groups.extend(keys.iter().cloned().map(Expr::Column));
        let aggregates = self.bind_all(plan, &aggregate.aggr_expr, &keys)?;
        let grouped = LogicalPlanBuilder::from(input)
            .aggregate(groups, aggregates)?
            .build()?;
        if !aggregate.group_expr.is_empty() {
            return Ok(Some((grouped, keys)));
        }

        // An aggregate without groups has a row for each value, also for one without rows.
        let is_grouped = Column::new_unqualified(self.names.next("__lakeserve_domain"));
        let mut columns: Vec<_> = grouped.schema().columns();
        columns.retain(|column| !keys.contains(column));
        let grouped = LogicalPlanBuilder::from(grouped)
            .project(
                (columns.iter().chain(&keys).cloned().map(Expr::Column))
                    .chain([lit(true).alias(&is_grouped.name)]),
            )?
            .build()?;
        let (values, all) = self.values()?;
        let joined = LogicalPlanBuilder::from(values)
            .join_on(grouped, JoinType::Left, same_values(&all, &keys))?
            .build()?;
        let mut output = vec![];
        for (expr, column) in aggregate.aggr_expr.iter().zip(aggregate.schema.columns()) {
            let mut function = expr;
            while let Expr::Alias(alias) = function {
                function = &alias.expr;
            }
            let Expr::AggregateFunction(function) = function else {
                return Ok(None);
            };
            let data_type = expr.get_type(aggregate.input.schema())?;
            let empty = function.func.default_value(&data_type)?;
            let value = Expr::Column(column.clone());
            output.push(if empty.is_null() {
                value
            } else {
                when(Expr::Column(is_grouped.clone()).is_null(), lit(empty))
                    .otherwise(value)?
                    .alias_qualified(column.relation, column.name)
            });
        }
        project(joined, output, all)
    }

    fn join_join(&self, join: &Join) -> Result<Joined> {
        let on = (join.on.iter())
            .map(|(left, right)| {
                binary_expr(
                    left.clone(),
                    match join.null_equality {
                        NullEquality::NullEqualsNull => Operator::IsNotDistinctFrom,
                        NullEquality::NullEqualsNothing => Operator::Eq,
                    },
                    right.clone(),
                )
            })
            .chain(join.filter.clone());
        if join.null_aware {
            return Ok(None);
        }
        let (keeps_left, keeps_right) = match join.join_type {
            JoinType::Inner => (false, false),
            JoinType::Left | JoinType::LeftSemi | JoinType::LeftAnti | JoinType::LeftMark => {
                (true, false)
            }
            JoinType::Right | JoinType::RightSemi | JoinType::RightAnti | JoinType::RightMark => {
                (false, true)
            }
            JoinType::Full => (true, true),
        };
        let joins_right = keeps_right || self.is_referred_to(&join.right)?;
        // The condition refers to the values, so that one of the inputs has to have them.
        let joins_left = keeps_left || self.is_referred_to(&join.left)? || !joins_right;
        let input = |is_joined: bool, input: &LogicalPlan| -> Result<Option<_>> {
            if is_joined {
                Ok(self.join(input)?.map(|(plan, keys)| (plan, Some(keys))))
            } else {
                Ok(Some((input.clone(), None)))
            }
        };
        let (Some((left, left_keys)), Some((right, right_keys))) = (
            input(joins_left, &join.left)?,
            input(joins_right, &join.right)?,
        ) else {
            return Ok(None);
        };
        let keys = match (&left_keys, &right_keys) {
            (_, Some(keys)) if keeps_right => keys,
            (Some(keys), _) | (None, Some(keys)) => keys,
            (None, None) => return Ok(None),
        };
        let mut on = on
            .map(|expr| self.bind(expr, keys))
            .collect::<Result<Vec<_>>>()?;
        if let (Some(left), Some(right)) = (&left_keys, &right_keys) {
            on.extend(same_values(left, right));
        }
        let joined = LogicalPlanBuilder::from(left)
            .join_on(right, join.join_type, on)?
            .build()?;
        let keys = keys.clone();
        let (JoinType::Full, Some(left), Some(right)) = (join.join_type, left_keys, right_keys)
        else {
            return Ok(Some((joined, keys)));
        };
        // A row of a full join has its value on the side that it comes from.
        let mut output = join
            .schema
            .columns()
            .into_iter()
            .map(Expr::Column)
            .collect::<Vec<_>>();
        let keys = (left.into_iter().zip(right))
            .map(|(left, right)| {
                let key = Column::new_unqualified(self.names.next("__lakeserve_domain"));
                let (left, right) = (Expr::Column(left), Expr::Column(right));
                // A null value is null on both sides.
                output.push(
                    when(left.clone().is_not_null(), left)
                        .otherwise(right)?
                        .alias(&key.name),
                );
                Ok(key)
            })
            .collect::<Result<Vec<_>>>()?;
        project(joined, output, vec![]).map(|plan| plan.map(|(plan, _)| (plan, keys)))
    }

    fn join_union(&self, union: &Union) -> Result<Joined> {
        let outputs = union.schema.columns();
        let names: Vec<_> = (outputs.iter().chain(&self.outer))
            .map(|_| self.names.next("__lakeserve_domain"))
            .collect();
        let mut inputs = vec![];
        for input in &union.inputs {
            let columns = input.schema().columns();
            let Some((input, keys)) = self.join(input)? else {
                return Ok(None);
            };
            let columns = (columns.into_iter().chain(keys).zip(&names))
                .map(|(column, name)| Expr::Column(column).alias(name));
            let input = LogicalPlanBuilder::from(input).project(columns)?.build()?;
            inputs.push(Arc::new(input));
        }
        let plan = LogicalPlan::Union(Union::try_new_with_loose_types(inputs)?);
        let mut columns = names.into_iter().map(Column::new_unqualified);
        let output: Vec<_> = (outputs.into_iter().zip(columns.by_ref()))
            .map(|(output, column)| {
                Expr::Column(column).alias_qualified(output.relation, output.name)
            })
            .collect();
        project(plan, output, columns.collect())
    }

    /// The first rows of `input` in `order` for each value.
    fn join_limit(
        &self,
        input: &LogicalPlan,
        order: Option<Vec<Sort>>,
        skip: usize,
        fetch: Option<usize>,
    ) -> Result<Joined> {
        let Some((input, keys)) = self.join(input)? else {
            return Ok(None);
        };
        let order_by = (order.unwrap_or_default().into_iter())
            .map(|sort| {
                let expr = self.bind(sort.expr, &keys)?;
                Ok(Sort { expr, ..sort })
            })
            .collect::<Result<Vec<_>>>()?;
        let rank = self.names.next("__lakeserve_limit_rank");
        let row_number = Expr::WindowFunction(Box::new(WindowFunction {
            fun: WindowFunctionDefinition::WindowUDF(row_number_udwf()),
            params: WindowFunctionParams {
                args: vec![],
                partition_by: keys.iter().cloned().map(Expr::Column).collect(),
                window_frame: WindowFrame::new((!order_by.is_empty()).then_some(false)),
                order_by,
                filter: None,
                null_treatment: None,
                distinct: false,
            },
        }))
        .alias(&rank);
        let rank = Expr::Column(Column::new_unqualified(rank));
        let first = (skip > 0).then(|| rank.clone().gt(lit(skip as u64)));
        let last = fetch.map(|fetch| rank.lt_eq(lit(skip.saturating_add(fetch) as u64)));
        let mut plan = LogicalPlanBuilder::from(input).window(vec![row_number])?;
        if let Some(predicate) = conjunction(first.into_iter().chain(last)) {
            plan = plan.filter(predicate)?;
        }
        Ok(Some((plan.build()?, keys)))
    }

    fn is_referred_to(&self, plan: &LogicalPlan) -> Result<bool> {
        let mut found = false;
        visit_outer_references(plan, &mut |column| found |= self.outer.contains(column))?;
        Ok(found)
    }

    /// The expressions of `plan`, bound to `keys` and with the names that they have in its output.
    fn bind_all(&self, plan: &LogicalPlan, exprs: &[Expr], keys: &[Column]) -> Result<Vec<Expr>> {
        let names = NamePreserver::new(plan);
        (exprs.iter())
            .map(|expr| {
                let name = names.save(expr);
                Ok(name.restore(self.bind(expr.clone(), keys)?))
            })
            .collect()
    }

    /// `expr` with the columns that have the value in place of its references to the outer ones.
    fn bind(&self, expr: Expr, keys: &[Column]) -> Result<Expr> {
        let key = |column: &Column| {
            let index = self.outer.iter().position(|outer| outer == column)?;
            keys.get(index).cloned()
        };
        // The references of a subquery within `expr` stay outer references.
        let bind_subquery = |mut subquery: Subquery| -> Result<Subquery> {
            let bind = |expr: Expr| {
                expr.transform_down(|expr| match expr {
                    Expr::OuterReferenceColumn(field, column) => Ok(match key(&column) {
                        Some(key) => Transformed::yes(Expr::OuterReferenceColumn(field, key)),
                        None => Transformed::no(Expr::OuterReferenceColumn(field, column)),
                    }),
                    expr => Ok(Transformed::no(expr)),
                })
            };
            subquery.subquery = Arc::new(
                Arc::unwrap_or_clone(subquery.subquery)
                    .transform_down_with_subqueries(|plan| {
                        let names = NamePreserver::new(&plan);
                        plan.map_expressions(|expr| {
                            let name = names.save(&expr);
                            Ok(bind(expr)?.update_data(|expr| name.restore(expr)))
                        })
                    })
                    .data()?,
            );
            subquery.outer_ref_columns = (subquery.outer_ref_columns.into_iter())
                .map(|expr| bind(expr).data())
                .collect::<Result<_>>()?;
            Ok(subquery)
        };
        expr.transform_down(|expr| {
            Ok(match expr {
                Expr::OuterReferenceColumn(field, column) => match key(&column) {
                    Some(key) => Transformed::yes(Expr::Column(key)),
                    None => Transformed::no(Expr::OuterReferenceColumn(field, column)),
                },
                Expr::ScalarSubquery(subquery) => {
                    Transformed::yes(Expr::ScalarSubquery(bind_subquery(subquery)?))
                }
                Expr::Exists(mut exists) => {
                    exists.subquery = bind_subquery(exists.subquery)?;
                    Transformed::yes(Expr::Exists(exists))
                }
                Expr::InSubquery(mut in_subquery) => {
                    in_subquery.subquery = bind_subquery(in_subquery.subquery)?;
                    Transformed::yes(Expr::InSubquery(in_subquery))
                }
                expr => Transformed::no(expr),
            })
        })
        .data()
    }
}

/// `columns` of `input` with `keys` beside them.
fn project(
    input: LogicalPlan,
    columns: impl IntoIterator<Item = Expr>,
    keys: Vec<Column>,
) -> Result<Joined> {
    let columns = (columns
        .into_iter()
        .chain(keys.iter().cloned().map(Expr::Column)))
    .collect();
    let plan = LogicalPlan::Projection(Projection::try_new(columns, Arc::new(input))?);
    Ok(Some((plan, keys)))
}

/// The conditions that `left` and `right` have the same value.
pub(crate) fn same_values(left: &[Column], right: &[Column]) -> impl Iterator<Item = Expr> {
    (left.iter().zip(right)).map(|(left, right)| {
        binary_expr(
            Expr::Column(left.clone()),
            Operator::IsNotDistinctFrom,
            Expr::Column(right.clone()),
        )
    })
}

/// Calls `visit` with each outer column that `plan` or a subquery within it refers to.
fn visit_outer_references(plan: &LogicalPlan, visit: &mut dyn FnMut(&Column)) -> Result<()> {
    plan.apply_with_subqueries(|node| {
        node.apply_expressions(|expr| {
            expr.apply(|expr| {
                if let Expr::OuterReferenceColumn(_, column) = expr {
                    visit(column);
                }
                Ok(TreeNodeRecursion::Continue)
            })
        })
    })?;
    Ok(())
}
