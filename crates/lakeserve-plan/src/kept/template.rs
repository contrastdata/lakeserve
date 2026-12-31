//! The optimized plan of all queries of one [shape](super::shape): PostgreSQL's generic plan,
//! which it keeps of a prepared statement, for queries that nobody prepared.
//!
//! The optimizer is given the query with a parameter, of which it knows only the type, in place of
//! each constant, so whatever it makes of the query holds for all constants. What they are worth
//! knowing for comes after it: which files and rows the scans read, what the joins are expected to
//! return and in which order they run are all decided as the physical plan is made, which each
//! query has of its own.
//!
//! Some rules do more for constants than for parameters, such as to compute aggregates over
//! different ranges of one table in one pass. The queries of such a shape are planned one by one.
//! To tell, the constants of the query that a template is made from are put into it, and the result
//! is compared with what the optimizer makes of that query itself.

use std::sync::Arc;

use arrow::datatypes::{DataType, Field};
use datafusion::execution::SessionState;
use datafusion::optimizer::Optimizer;
use datafusion::optimizer::simplify_expressions::ExprSimplifier;
use datafusion_common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion_common::{DFSchema, Result, ScalarValue, internal_err, plan_err};
use datafusion_expr::expr::Placeholder;
use datafusion_expr::simplify::SimplifyContext;
use datafusion_expr::utils::split_conjunction;
use datafusion_expr::{Expr, ExprSchemable, LogicalPlan};

use super::is_repeatable;

/// What the names of the parameters that stand for constants begin with. No statement has a
/// parameter of such a name.
const CONSTANT: &str = "$constant ";
/// What the names of those begin with that stand for what is computed of constants alone.
const COMPUTED: &str = "$computed ";

/// The parameter that stands for the constant `index`, of `data_type`.
pub(crate) fn parameter(index: usize, data_type: DataType) -> Placeholder {
    named(CONSTANT, index, data_type)
}

fn named(kind: &str, index: usize, data_type: DataType) -> Placeholder {
    let field = Field::new("", data_type, false);
    Placeholder::new_with_field(format!("{kind}{index}"), Some(Arc::new(field)))
}

/// The rules that a template's plan goes through again with the constants in it.
#[derive(Debug, Clone, Copy)]
enum Finish {
    /// Those that fold what is computed of constants.
    Simplify,
    /// Also those that hand a filter to its scan, which takes some only once their constants are
    /// known, as when it compares a decimal column with an integer.
    PushDown,
}

impl Finish {
    fn rules(self) -> &'static [&'static str] {
        match self {
            Self::Simplify => &["simplify_expressions"],
            Self::PushDown => &[
                "simplify_expressions",
                "push_down_filter",
                "optimize_projections",
            ],
        }
    }
}

/// How the optimized plan of a shape becomes that of a query of the shape.
#[derive(Debug)]
pub(super) struct Template {
    /// What is computed of constants alone, by the indexes of the parameters that stand for it.
    computed: Vec<Expr>,
    finish: Finish,
}

impl Template {
    /// The optimized plan of the shape that resolved to `shape`, and how to put constants into
    /// it; none if that makes another plan of the query with `constants` than `optimized`, which
    /// the optimizer made of it.
    pub fn try_new(
        shape: LogicalPlan,
        constants: &[ScalarValue],
        optimized: &LogicalPlan,
        state: &SessionState,
    ) -> Result<Option<(LogicalPlan, Self)>> {
        let analyzed =
            (state.analyzer()).execute_and_check(shape, state.config_options(), |_, _| {})?;
        // Type coercion has put the casts of constants in place by now.
        let mut computed = vec![];
        let plan = fold(analyzed, &mut computed)?;
        let plan = state.optimizer().optimize(plan, state, |_, _| {})?;
        let expected = comparable(optimized)?;
        let mut template = Self {
            computed,
            finish: Finish::Simplify,
        };
        for finish in [Finish::Simplify, Finish::PushDown] {
            template.finish = finish;
            let query = template.fill(&plan, constants, state)?;
            if comparable(&query)? == expected {
                return Ok(Some((plan, template)));
            }
        }
        Ok(None)
    }

    /// `plan`, that of the shape, with `constants` in the places of its parameters. Fails if what
    /// is computed of them fails or is null, as nothing in the plan expects that.
    pub fn fill(
        &self,
        plan: &LogicalPlan,
        constants: &[ScalarValue],
        state: &SessionState,
    ) -> Result<LogicalPlan> {
        let value = |id: &str| -> Option<&ScalarValue> {
            constants.get(id.strip_prefix(CONSTANT)?.parse::<usize>().ok()?)
        };
        let simplifier = ExprSimplifier::new(
            SimplifyContext::builder()
                .with_config_options(Arc::clone(state.config_options()))
                .build(),
        );
        let computed = self
            .computed
            .iter()
            .map(|expr| {
                let expr = replace(expr.clone(), &value).data()?;
                match simplifier.simplify(expr)? {
                    Expr::Literal(value, _) if !value.is_null() => Ok(value),
                    other => plan_err!("no constant: {other}"),
                }
            })
            .collect::<Result<Vec<_>>>()?;
        let value = |id: &str| match id.strip_prefix(COMPUTED) {
            Some(index) => computed.get(index.parse::<usize>().ok()?),
            None => value(id),
        };
        let plan = plan
            .clone()
            .transform_down_with_subqueries(|plan| {
                plan.map_expressions(|expr| replace(expr, &value))
            })
            .data()?;
        let names = self.finish.rules();
        let rules = (state.optimizer().rules.iter())
            .filter(|rule| names.contains(&rule.name()))
            .cloned()
            .collect();
        Optimizer::with_rules(rules).optimize(plan, state, |_, _| {})
    }
}

/// `state` for a query that is optimized as if it were the first of its session, so that what the
/// optimizer names does not tell its plans apart.
pub(super) fn first_query(state: &SessionState) -> SessionState {
    let mut state = state.clone();
    state.execution_props_mut().alias_generator = Arc::default();
    state
}

/// `expr` with the values that `value` has for the parameters in it.
fn replace<'a>(
    expr: Expr,
    value: &impl Fn(&str) -> Option<&'a ScalarValue>,
) -> Result<Transformed<Expr>> {
    expr.transform_up(|expr| {
        let Expr::Placeholder(Placeholder { id, .. }) = &expr else {
            return Ok(Transformed::no(expr));
        };
        match value(id) {
            Some(value) => Ok(Transformed::yes(Expr::Literal(value.clone(), None))),
            None if id.starts_with(CONSTANT) || id.starts_with(COMPUTED) => {
                internal_err!("a plan kept for queries of a shape has the unknown parameter {id}")
            }
            None => Ok(Transformed::no(expr)),
        }
    })
}

/// `plan` with a parameter in place of each expression that is made of parameters and constants
/// alone, as the optimizer would have the value in place of one of constants. Adds these
/// expressions to `computed`.
fn fold(plan: LogicalPlan, computed: &mut Vec<Expr>) -> Result<LogicalPlan> {
    plan.transform_down_with_subqueries(|plan| {
        plan.map_expressions(|expr| {
            expr.transform_down(|expr| {
                if matches!(expr, Expr::Placeholder(_)) || !is_computed(&expr)? {
                    return Ok(Transformed::no(expr));
                }
                let data_type = expr.get_type(&DFSchema::empty())?;
                let parameter = named(COMPUTED, computed.len(), data_type);
                computed.push(expr);
                Ok(Transformed::yes(Expr::Placeholder(parameter)))
            })
        })
    })
    .data()
}

/// Whether `expr` has a parameter, and no value that changes from row to row or run to run.
fn is_computed(expr: &Expr) -> Result<bool> {
    let (mut has_parameter, mut is_constant) = (false, true);
    expr.apply(|expr| {
        match expr {
            Expr::Placeholder(_) => has_parameter = true,
            Expr::Literal(..)
            | Expr::Cast(_)
            | Expr::TryCast(_)
            | Expr::BinaryExpr(_)
            | Expr::Negative(_)
            | Expr::ScalarFunction(_) => {}
            _ => is_constant = false,
        }
        Ok(match is_constant {
            true => TreeNodeRecursion::Continue,
            false => TreeNodeRecursion::Stop,
        })
    })?;
    Ok(has_parameter && is_constant && is_repeatable(expr)?)
}

/// The text of `plan` by which two plans of one query are compared: with its schemas, and with the
/// filters of each scan in one order, as they are given in that of the rules that found them.
pub(super) fn comparable(plan: &LogicalPlan) -> Result<String> {
    let plan = plan
        .clone()
        .transform_down_with_subqueries(|plan| {
            let LogicalPlan::TableScan(mut scan) = plan else {
                return Ok(Transformed::no(plan));
            };
            scan.filters = (scan.filters.iter())
                .flat_map(split_conjunction)
                .cloned()
                .collect();
            scan.filters.sort_by_cached_key(Expr::to_string);
            Ok(Transformed::yes(LogicalPlan::TableScan(scan)))
        })
        .data()?;
    Ok(plan.display_indent_schema().to_string())
}
