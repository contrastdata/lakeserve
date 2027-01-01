//! Metrics computed over the rows that flow through a point of a query: `DataFrame.observe`.

use std::collections::BTreeSet;
use std::fmt::{self, Write};
use std::hash::{DefaultHasher, Hasher};
use std::sync::Arc;

use datafusion::arrow::datatypes::{Field, Schema};
use datafusion::datasource::provider_as_source;
use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion_expr::{Expr, Extension, LogicalPlan, LogicalPlanBuilder};
use lakeserve_common::spec;
use lakeserve_common_datafusion::observation::{Observation, ObservedRows};
use lakeserve_logical_plan::observe::ObserveNode;

use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::expression::NamedExpr;
use crate::resolver::state::PlanResolverState;

/// The name of the observed rows in the plan of the metrics.
const OBSERVED_ROWS: &str = "observed_rows";

impl PlanResolver<'_> {
    pub(super) async fn resolve_query_collect_metrics(
        &self,
        input: spec::QueryPlan,
        name: String,
        metrics: Vec<spec::Expr>,
        plan_id: Option<i64>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        if name.is_empty() {
            return Err(invalid_metrics(
                "MISSING_NAME",
                "The observed metrics should be named.",
            ));
        }
        let source = digest(&(&input, &metrics));
        let input = self
            .resolve_query_plan_with_hidden_fields(input, state)
            .await?;
        let mut scope = state.enter_aggregate_subquery_scope();
        let state = scope.state();
        let metrics = self
            .resolve_named_expressions(metrics, input.schema(), state)
            .await?;
        for metric in &metrics {
            check_metric(metric)?;
        }

        // The metrics are an aggregation of the columns they use, whose rows the query gives.
        let schema = input.schema();
        let used = metrics
            .iter()
            .flat_map(|metric| metric.expr.column_refs())
            .filter_map(|column| schema.maybe_index_of_column(column))
            .collect::<BTreeSet<_>>();
        let columns = schema.columns();
        let observed = used
            .iter()
            .map(|index| Expr::Column(columns[*index].clone()));
        let observed = observed.collect();
        let fields = used.iter().map(|index| {
            let field = schema.field(*index);
            Field::new(field.name(), field.data_type().clone(), true)
                .with_metadata(field.metadata().clone())
        });
        let rows = Arc::new(ObservedRows::new(Arc::new(Schema::new(
            fields.collect::<Vec<_>>(),
        ))));
        let rows = LogicalPlanBuilder::scan(OBSERVED_ROWS, provider_as_source(rows), None)?;
        // The metrics name the columns as the query does.
        let named = used.iter().enumerate().map(|(position, index)| {
            let column = columns[*index].clone();
            let (qualifier, field) = rows.schema().qualified_field(position);
            Expr::from((qualifier, field)).alias_qualified(column.relation, column.name)
        });
        let named = named.collect::<Vec<_>>();
        let rows = match named.is_empty() {
            true => rows,
            false => rows.project(named)?,
        };
        let rows = rows.build()?;
        let metrics = self.rewrite_aggregate(rows, metrics, vec![], None, false, state)?;

        let keys = metrics
            .schema()
            .fields()
            .iter()
            .map(|field| Ok(state.get_field_info(field.name())?.name().to_string()))
            .collect::<PlanResult<_>>()?;
        let observation = Arc::new(Observation::new(name, plan_id, keys, source));
        Ok(LogicalPlan::Extension(Extension {
            node: Arc::new(ObserveNode::new(
                Arc::new(input),
                observed,
                Arc::new(metrics),
                observation,
            )),
        }))
    }
}

/// Refuses what Spark does not compute as a metric: one row comes from aggregates, and is the
/// same if a part of the query runs again.
fn check_metric(metric: &NamedExpr) -> PlanResult<()> {
    let name = || metric.name.join(", ");
    let mut refused = None;
    metric.expr.apply(|expr| {
        refused = match expr {
            Expr::AggregateFunction(function) => {
                let mut nested = false;
                for argument in &function.params.args {
                    nested |= argument.exists(|e| Ok(matches!(e, Expr::AggregateFunction(_))))?;
                }
                match nested {
                    true => Some(invalid_metrics(
                        "NESTED_AGGREGATES_UNSUPPORTED",
                        &format!(
                            "Nested aggregates are not allowed in observed metrics, but found: \
                             \"{}\".",
                            name()
                        ),
                    )),
                    false => return Ok(TreeNodeRecursion::Jump),
                }
            }
            Expr::WindowFunction(_) => Some(invalid_metrics(
                "WINDOW_EXPRESSIONS_UNSUPPORTED",
                &format!(
                    "Window expressions are not allowed in observed metrics, but found: \"{}\".",
                    name()
                ),
            )),
            Expr::Column(_) => Some(invalid_metrics(
                "NON_AGGREGATE_FUNC_ARG_IS_ATTRIBUTE",
                &format!(
                    "Attribute \"{}\" can only be used as an argument to an aggregate function.",
                    name()
                ),
            )),
            _ => None,
        };
        Ok(match refused {
            Some(_) => TreeNodeRecursion::Stop,
            None => TreeNodeRecursion::Continue,
        })
    })?;
    if refused.is_none() && metric.expr.is_volatile() {
        refused = Some(invalid_metrics(
            "NON_AGGREGATE_FUNC_ARG_IS_NON_DETERMINISTIC",
            &format!(
                "Non-deterministic expression \"{}\" can only be used as an argument to an \
                 aggregate function.",
                name()
            ),
        ));
    }
    refused.map_or(Ok(()), Err)
}

fn invalid_metrics(reason: &str, message: &str) -> PlanError {
    PlanError::analysis(format!(
        "[INVALID_OBSERVED_METRICS.{reason}] Invalid observed metrics. {message} SQLSTATE: 42K0E"
    ))
}

/// A digest of `value` as its `Debug` format has it.
fn digest(value: &impl fmt::Debug) -> u64 {
    struct Digest(DefaultHasher);
    impl Write for Digest {
        fn write_str(&mut self, text: &str) -> fmt::Result {
            self.0.write(text.as_bytes());
            Ok(())
        }
    }
    let mut digest = Digest(DefaultHasher::new());
    // A digest takes every text.
    let _ = write!(digest, "{value:?}");
    digest.0.finish()
}
