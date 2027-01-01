use datafusion::optimizer::{AnalyzerRule, ApplyOrder, OptimizerConfig, OptimizerRule};
use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::Transformed;
use datafusion_common::{DFSchema, Result};
use datafusion_expr::utils::merge_schema;
use datafusion_expr::{Expr, LogicalPlan};
use lakeserve_common_datafusion::logical_expr::plan_has_expression;

#[derive(Debug, Default)]
pub struct ResolveLambdaVariables;

impl AnalyzerRule for ResolveLambdaVariables {
    fn analyze(&self, plan: LogicalPlan, _: &ConfigOptions) -> Result<LogicalPlan> {
        Ok(resolve(plan)?.data)
    }

    fn name(&self) -> &str {
        "resolve_lambda_variables"
    }
}

/// Re-resolves lambda variable fields after the other optimizer rules have run.
///
/// Rules such as constant folding can change the type or nullability of a
/// higher-order function's value arguments (e.g. an array literal whose element
/// field becomes non-nullable once folded into a literal), leaving the lambda
/// variable fields resolved during logical planning stale. The physical planner
/// compares those fields against the planning schema with strict equality, so
/// they are refreshed here.
impl OptimizerRule for ResolveLambdaVariables {
    fn name(&self) -> &str {
        "resolve_lambda_variables"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        None
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        resolve(plan)
    }
}

/// Resolves the lambda variables of `plan`, which is left as it is if it has none: resolving
/// takes every expression of the plan apart and merges the schemas of the inputs of every node.
fn resolve(plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
    let has_lambdas = plan_has_expression(&plan, |expression| {
        matches!(
            expression,
            Expr::HigherOrderFunction(_) | Expr::LambdaVariable(_)
        )
    })?;
    if !has_lambdas {
        return Ok(Transformed::no(plan));
    }
    plan.transform_with_subqueries(|plan| {
        let mut schema = merge_schema(&plan.inputs());
        // A scan has no input; the filters that it has taken over are of its table's columns.
        if let LogicalPlan::TableScan(scan) = &plan {
            let columns = scan.source.schema();
            schema.merge(&DFSchema::try_from_qualified_schema(
                scan.table_name.clone(),
                &columns,
            )?);
        }
        plan.map_expressions(|expr| expr.resolve_lambda_variables(&schema))
    })
}
