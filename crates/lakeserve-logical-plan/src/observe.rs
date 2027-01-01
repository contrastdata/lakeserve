use std::fmt::Formatter;
use std::sync::Arc;

use datafusion_common::tree_node::TreeNodeRecursion;
use datafusion_common::{DFSchemaRef, Result, plan_err};
use datafusion_expr::{Expr, LogicalPlan, UserDefinedLogicalNodeCore};
use lakeserve_common_datafusion::observation::Observation;

/// Returns the rows of its input, and computes metrics over them on the way: `DataFrame.observe`.
///
/// What is above it does not change which rows it sees: no filter or limit moves below it. Only
/// columns that neither the query nor the metrics use are left out.
#[derive(Clone, Debug, Eq, PartialEq, PartialOrd, Hash)]
pub struct ObserveNode {
    input: Arc<LogicalPlan>,
    /// The columns of `input` that the metrics use.
    observed: Vec<Expr>,
    /// The metrics, as one row: a plan over a scan of `ObservedRows` with these columns.
    metrics: Arc<LogicalPlan>,
    observation: Arc<Observation>,
}

impl ObserveNode {
    pub fn new(
        input: Arc<LogicalPlan>,
        observed: Vec<Expr>,
        metrics: Arc<LogicalPlan>,
        observation: Arc<Observation>,
    ) -> Self {
        Self {
            input,
            observed,
            metrics,
            observation,
        }
    }

    pub fn observed(&self) -> &[Expr] {
        &self.observed
    }

    pub fn observation(&self) -> &Arc<Observation> {
        &self.observation
    }
}

impl UserDefinedLogicalNodeCore for ObserveNode {
    fn name(&self) -> &str {
        "Observe"
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![&self.input, &self.metrics]
    }

    fn schema(&self) -> &DFSchemaRef {
        self.input.schema()
    }

    fn expressions(&self) -> Vec<Expr> {
        self.observed.clone()
    }

    fn fmt_for_explain(&self, f: &mut Formatter) -> std::fmt::Result {
        write!(f, "{}: {}", self.name(), self.observation.name())
    }

    fn with_exprs_and_inputs(&self, exprs: Vec<Expr>, inputs: Vec<LogicalPlan>) -> Result<Self> {
        let Ok([input, metrics]) = <[LogicalPlan; 2]>::try_from(inputs) else {
            return plan_err!("{} requires exactly two inputs", self.name());
        };
        Ok(Self {
            input: Arc::new(input),
            observed: exprs,
            metrics: Arc::new(metrics),
            observation: Arc::clone(&self.observation),
        })
    }

    fn necessary_children_exprs(&self, output_columns: &[usize]) -> Option<Vec<Vec<usize>>> {
        let schema = self.input.schema();
        let mut needed = output_columns.to_vec();
        for column in self.observed.iter().flat_map(Expr::column_refs) {
            needed.push(schema.maybe_index_of_column(column)?);
        }
        needed.sort_unstable();
        needed.dedup();
        let metrics = (0..self.metrics.schema().fields().len()).collect();
        Some(vec![needed, metrics])
    }
}

/// The observations of `plan`, each of them once. Two different ones cannot have the same name.
pub fn observations(plan: &LogicalPlan) -> Result<Vec<Arc<Observation>>> {
    let mut found = Vec::<Arc<Observation>>::new();
    plan.apply_with_subqueries(|plan| {
        if let LogicalPlan::Extension(extension) = plan
            && let Some(node) = extension.node.as_any().downcast_ref::<ObserveNode>()
        {
            let observation = node.observation();
            let name = observation.name();
            match found.iter().find(|other| other.name() == name) {
                Some(other) if !other.same_source(observation) => {
                    return plan_err!(
                        "[DUPLICATED_METRICS_NAME] The metric name is not unique: {name}. The \
                         same name cannot be used for metrics with different results.\n\
                         However multiple instances of metrics with with same result and name are \
                         allowed (e.g. self-joins)."
                    );
                }
                Some(_) => {}
                None => found.push(Arc::clone(observation)),
            }
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(found)
}
