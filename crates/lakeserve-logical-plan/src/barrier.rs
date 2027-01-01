use std::fmt::Formatter;
use std::sync::Arc;

use datafusion_common::{DFSchemaRef, plan_err};
use datafusion_expr::{Expr, LogicalPlan, UserDefinedLogicalNodeCore};
use lakeserve_common_datafusion::utils::items::ItemTaker;

/// A logical plan node that represents a plan with preconditions.
/// The precondition plans must be executed before the main plan.
/// For example, this is useful for executing catalog operations before physical execution
/// of the main plan. Such catalog operations are not supposed to be executed when
/// resolving the logical plan since the plan resolver should not have side effects.
///
/// The completion plans are executed after the main plan, and only if it succeeds: a catalog
/// registers a new table once its rows are written.
#[derive(Clone, Debug, Eq, PartialEq, PartialOrd, Hash)]
pub struct BarrierNode {
    preconditions: Vec<Arc<LogicalPlan>>,
    completions: Vec<Arc<LogicalPlan>>,
    plan: Arc<LogicalPlan>,
}

impl BarrierNode {
    pub fn new(preconditions: Vec<Arc<LogicalPlan>>, plan: Arc<LogicalPlan>) -> Self {
        Self {
            preconditions,
            completions: vec![],
            plan,
        }
    }

    pub fn with_completions(mut self, completions: Vec<Arc<LogicalPlan>>) -> Self {
        self.completions = completions;
        self
    }

    pub fn preconditions(&self) -> &[Arc<LogicalPlan>] {
        &self.preconditions
    }

    pub fn completions(&self) -> &[Arc<LogicalPlan>] {
        &self.completions
    }

    pub fn plan(&self) -> &LogicalPlan {
        &self.plan
    }
}

impl UserDefinedLogicalNodeCore for BarrierNode {
    fn name(&self) -> &str {
        "Barrier"
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        self.preconditions
            .iter()
            .chain(&self.completions)
            .map(|x| x.as_ref())
            .chain(std::iter::once(self.plan.as_ref()))
            .collect()
    }

    fn schema(&self) -> &DFSchemaRef {
        self.plan.schema()
    }

    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }

    fn fmt_for_explain(&self, f: &mut Formatter) -> std::fmt::Result {
        write!(f, "{}", self.name())?;
        Ok(())
    }

    fn with_exprs_and_inputs(
        &self,
        exprs: Vec<Expr>,
        mut inputs: Vec<LogicalPlan>,
    ) -> datafusion_common::Result<Self> {
        exprs.zero()?;
        if inputs.len() != self.inputs().len() {
            return plan_err!("{} requires {} inputs", self.name(), self.inputs().len());
        }
        let completions = inputs.split_off(self.preconditions.len());
        let mut completions = completions.into_iter().map(Arc::new).collect::<Vec<_>>();
        let Some(plan) = completions.pop() else {
            return plan_err!("{} requires at least one input", self.name());
        };
        Ok(Self {
            preconditions: inputs.into_iter().map(Arc::new).collect(),
            completions,
            plan,
        })
    }

    fn necessary_children_exprs(&self, _output_columns: &[usize]) -> Option<Vec<Vec<usize>>> {
        None
    }
}
