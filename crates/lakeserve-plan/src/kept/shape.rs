//! The shape of a query: what is left of it once the constants that its conditions compare with
//! are taken out. Queries that differ in those constants alone, as those of an application or a
//! dashboard with a filter do, have the same shape, and one plan does for all of them (see
//! [`template`](super::template)).

use lakeserve_common::spec::{self, Expr, Literal, QueryNode, QueryPlan};

use crate::resolver::PlanResolver;

/// A query without the constants that its conditions compare with.
pub(super) struct Shape {
    /// The query, with an [`Expr::Parameter`] in place of each of these constants.
    pub query: QueryPlan,
    /// The constants, by the indexes of their parameters.
    pub constants: Vec<Literal>,
}

impl Shape {
    /// The shape of `query`, which may be kept; none if it compares with no constant.
    pub fn of(query: &QueryPlan, resolver: &PlanResolver<'_>) -> Option<Self> {
        let mut shaper = Shaper {
            resolver,
            constants: vec![],
            binds: false,
        };
        // Most queries that run once have a constant, so the copy is seldom in vain.
        let mut query = query.clone();
        shaper.query(&mut query);
        (!shaper.binds && !shaper.constants.is_empty()).then_some(Self {
            query,
            constants: shaper.constants,
        })
    }
}

/// Takes constants out of the conditions of filters and joins and of `HAVING`. Whatever it leaves
/// is part of the shape: elsewhere, a constant may name a column of the result, or tell the
/// resolver what to do.
struct Shaper<'a> {
    resolver: &'a PlanResolver<'a>,
    constants: Vec<Literal>,
    /// Whether the query binds parameters of its own, whose values are part of the text.
    binds: bool,
}

impl Shaper<'_> {
    fn query(&mut self, plan: &mut QueryPlan) {
        match &mut plan.node {
            QueryNode::Filter { input, condition } => {
                self.query(input);
                self.condition(condition);
            }
            QueryNode::Join(spec::Join {
                left,
                right,
                join_criteria,
                ..
            }) => {
                self.query(left);
                self.query(right);
                if let Some(spec::JoinCriteria::On(condition)) = join_criteria {
                    self.condition(condition);
                }
            }
            QueryNode::Aggregate(spec::Aggregate {
                input,
                grouping: _,
                aggregate,
                having,
                with_grouping_expressions: _,
            }) => {
                self.query(input);
                self.subqueries(aggregate);
                if let Some(having) = having {
                    self.condition(having);
                }
            }
            QueryNode::Project { input, expressions } => {
                if let Some(input) = input {
                    self.query(input);
                }
                self.subqueries(expressions);
            }
            QueryNode::LateralJoin { left, right, .. }
            | QueryNode::SetOperation(spec::SetOperation { left, right, .. }) => {
                self.query(left);
                self.query(right);
            }
            QueryNode::UnionAll { inputs } => inputs.iter_mut().for_each(|input| self.query(input)),
            QueryNode::WithCtes { input, ctes, .. } => {
                for cte in ctes {
                    self.query(&mut cte.query);
                }
                self.query(input);
            }
            QueryNode::WithRelations { root, references } => {
                self.query(root);
                references.iter_mut().for_each(|input| self.query(input));
            }
            QueryNode::Sort { input, .. }
            | QueryNode::Limit { input, .. }
            | QueryNode::Deduplicate(spec::Deduplicate { input, .. })
            | QueryNode::Drop { input, .. }
            | QueryNode::WithColumns { input, .. }
            | QueryNode::SubqueryAlias { input, .. }
            | QueryNode::TableAlias { input, .. }
            | QueryNode::ToDf { input, .. }
            | QueryNode::WithColumnsRenamed { input, .. }
            | QueryNode::NamedWindows { input, .. } => self.query(input),
            // Every statement of a client comes in one of these.
            QueryNode::WithParameters {
                input,
                positional_arguments,
                named_arguments,
            } if positional_arguments.is_empty() && named_arguments.is_empty() => self.query(input),
            QueryNode::WithParameters { .. } => self.binds = true,
            _ => {}
        }
    }

    /// Takes the constants out of the conditions of the subqueries that `exprs` hold at the top
    /// or as the arguments of functions.
    fn subqueries(&mut self, exprs: &mut [Expr]) {
        for expr in exprs {
            match expr {
                Expr::ScalarSubquery { subquery } | Expr::Exists { subquery, .. } => {
                    self.query(subquery);
                }
                Expr::Alias { expr, .. } | Expr::Cast { expr, .. } => {
                    self.subqueries(std::slice::from_mut(expr));
                }
                Expr::UnresolvedFunction(function) => self.subqueries(&mut function.arguments),
                _ => {}
            }
        }
    }

    fn condition(&mut self, expr: &mut Expr) {
        match expr {
            Expr::UnresolvedFunction(function) => {
                let compares = is_one_of(function, &["==", "!=", "<", "<=", ">", ">=", "<=>"])
                    && function.arguments.len() == 2;
                for argument in &mut function.arguments {
                    if !(compares && self.take(argument)) {
                        self.condition(argument);
                    }
                }
            }
            Expr::Between {
                expr, low, high, ..
            } => {
                self.condition(expr);
                for bound in [low, high] {
                    if !self.take(bound) {
                        self.condition(bound);
                    }
                }
            }
            Expr::InList { expr, list, .. } => {
                self.condition(expr);
                for item in list {
                    self.take(item);
                }
            }
            Expr::InSubquery { expr, subquery, .. } => {
                self.condition(expr);
                self.query(subquery);
            }
            Expr::ScalarSubquery { subquery } | Expr::Exists { subquery, .. } => {
                self.query(subquery);
            }
            Expr::Alias { expr, .. }
            | Expr::Cast { expr, .. }
            | Expr::IsFalse(expr)
            | Expr::IsNotFalse(expr)
            | Expr::IsTrue(expr)
            | Expr::IsNotTrue(expr)
            | Expr::IsNull(expr)
            | Expr::IsNotNull(expr)
            | Expr::IsUnknown(expr)
            | Expr::IsNotUnknown(expr) => self.condition(expr),
            _ => {}
        }
    }

    /// Takes the constants out of `expr` if it is made of nothing else, as `date '2020-01-31' +
    /// interval 1 month` is. Returns whether it is.
    fn take(&mut self, expr: &mut Expr) -> bool {
        if !is_constant(expr) {
            return false;
        }
        self.take_all(expr);
        true
    }

    fn take_all(&mut self, expr: &mut Expr) {
        let constant = match expr {
            Expr::Literal(literal) => Some(literal.clone()),
            Expr::UnresolvedDate { value } => PlanResolver::date_literal(value).ok(),
            Expr::UnresolvedTimestamp {
                value,
                timestamp_type,
            } => self
                .resolver
                .timestamp_literal(value, timestamp_type.clone())
                .ok(),
            Expr::Cast { expr, .. } => return self.take_all(expr),
            Expr::UnresolvedFunction(function) => {
                return function
                    .arguments
                    .iter_mut()
                    .for_each(|argument| self.take_all(argument));
            }
            _ => None,
        };
        // One that is left, such as an interval or a null, is part of the shape.
        if let Some(constant) = constant
            && let Some(like) = zero(&constant)
        {
            *expr = Expr::Parameter {
                index: self.constants.len(),
                like: Box::new(like),
            };
            self.constants.push(constant);
        }
    }
}

fn is_one_of(function: &spec::UnresolvedFunction, names: &[&str]) -> bool {
    matches!(function.function_name.parts(), [name] if names.contains(&name.as_ref()))
        && !function.is_user_defined_function
        && !function.is_distinct
        && function.named_arguments.is_empty()
        && function.filter.is_none()
        && function.order_by.is_none()
}

fn is_constant(expr: &Expr) -> bool {
    match expr {
        Expr::Literal(_) | Expr::UnresolvedDate { .. } | Expr::UnresolvedTimestamp { .. } => true,
        Expr::Cast { expr, .. } => is_constant(expr),
        Expr::UnresolvedFunction(function) => {
            is_one_of(function, &["+", "-", "*", "/"]) && function.arguments.iter().all(is_constant)
        }
        _ => false,
    }
}

/// The zero of the type of `literal`; none if a plan should know the value: a null, or a boolean,
/// which conditions are simplified by.
fn zero(literal: &Literal) -> Option<Literal> {
    Some(match literal {
        Literal::Int8 { value: Some(_) } => Literal::Int8 { value: Some(0) },
        Literal::Int16 { value: Some(_) } => Literal::Int16 { value: Some(0) },
        Literal::Int32 { value: Some(_) } => Literal::Int32 { value: Some(0) },
        Literal::Int64 { value: Some(_) } => Literal::Int64 { value: Some(0) },
        Literal::Float32 { value: Some(_) } => Literal::Float32 { value: Some(0.0) },
        Literal::Float64 { value: Some(_) } => Literal::Float64 { value: Some(0.0) },
        Literal::Decimal128 {
            precision,
            scale,
            value: Some(_),
        } => Literal::Decimal128 {
            precision: *precision,
            scale: *scale,
            value: Some(0),
        },
        Literal::Date32 { days: Some(_) } => Literal::Date32 { days: Some(0) },
        Literal::TimestampMicrosecond {
            microseconds: Some(_),
            timestamp_type,
        } => Literal::TimestampMicrosecond {
            microseconds: Some(0),
            timestamp_type: timestamp_type.clone(),
        },
        Literal::Utf8 { value: Some(_) } => Literal::Utf8 {
            value: Some(String::new()),
        },
        _ => return None,
    })
}
