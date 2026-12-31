use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, FieldRef};
use datafusion_common::tree_node::TreeNode;
use datafusion_common::{DFSchema, DFSchemaRef};
use datafusion_expr::{
    EmptyRelation, Expr, ExprSchemable, Extension, LogicalPlan, LogicalPlanBuilder, Projection, lit,
};
use lakeserve_catalog::manager::CatalogManager;
use lakeserve_catalog::session_variable::{SessionVariable, SessionVariables};
use lakeserve_common::spec;
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;
use lakeserve_function::scalar::spark_cast::SparkCastMode;
use lakeserve_physical_plan::session_variable::SessionVariableAction;

use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::state::PlanResolverState;
use crate::session_variable::SessionVariableNode;

/// The name of a variable, without the namespace of variables.
pub(super) fn session_variable_name(name: &spec::ObjectName) -> PlanResult<String> {
    SessionVariables::unqualified(name.parts())
        .map(str::to_string)
        .ok_or_else(|| {
            PlanError::analysis(format!(
                "variable {name:?} must be in the namespace SYSTEM.SESSION"
            ))
        })
}

fn session_variable_names(names: &[spec::ObjectName]) -> PlanResult<Vec<String>> {
    let names = names
        .iter()
        .map(session_variable_name)
        .collect::<PlanResult<Vec<_>>>()?;
    SessionVariables::check_distinct(&names)?;
    Ok(names)
}

impl PlanResolver<'_> {
    pub(super) async fn resolve_command_declare_session_variables(
        &self,
        names: Vec<spec::ObjectName>,
        replace: bool,
        data_type: Option<spec::DataType>,
        default: Option<spec::Expr>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        if data_type.is_none() && default.is_none() {
            return Err(PlanError::invalid(
                "a variable must be declared with a type or a default",
            ));
        }
        let names = session_variable_names(&names)?;
        let schema: DFSchemaRef = Arc::new(DFSchema::empty());
        let default = match default {
            Some(default) => self.resolve_expression(default, &schema, state).await?,
            None => lit(datafusion_common::ScalarValue::Null),
        };
        if default.exists(|x| {
            Ok(matches!(
                x,
                Expr::ScalarSubquery(_) | Expr::InSubquery(_) | Expr::Exists(_)
            ))
        })? {
            return Err(PlanError::analysis(
                "the default of a variable cannot contain a subquery",
            ));
        }
        let field = match data_type {
            Some(data_type) => Arc::new(self.cast_target(&data_type, state)?),
            None => default.to_field(&schema)?.1,
        };
        let default = self.cast_to_session_variable(default, &field, &schema)?;
        let input = one_row(vec![default.clone()])?;
        let action = SessionVariableAction::Declare {
            names,
            field,
            default: Box::new(default),
            replace,
        };
        Ok(session_variable_plan(input, action))
    }

    pub(super) async fn resolve_command_set_session_variables(
        &self,
        names: Vec<spec::ObjectName>,
        values: spec::SessionVariableValues,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let names = session_variable_names(&names)?;
        let manager = self.ctx.extension::<CatalogManager>()?;
        let variables = names
            .iter()
            .map(|name| Ok(manager.session_variables().get(name)?))
            .collect::<PlanResult<Vec<_>>>()?;
        let input = match values {
            spec::SessionVariableValues::Expressions(values) => {
                self.session_variable_values(values, &variables, state)
                    .await?
            }
            spec::SessionVariableValues::Query(query) => {
                let plan = self.resolve_query_plan(*query, state).await?;
                let columns = plan.schema().columns();
                if columns.len() != variables.len() {
                    return Err(PlanError::analysis(format!(
                        "SET VARIABLE has {} variables, but the query returns {} columns",
                        variables.len(),
                        columns.len()
                    )));
                }
                let schema = plan.schema().clone();
                let values = columns
                    .into_iter()
                    .zip(&variables)
                    .map(|(column, variable)| {
                        let column = Expr::Column(column);
                        self.cast_to_session_variable(column, variable.field(), &schema)
                    })
                    .collect::<PlanResult<Vec<_>>>()?;
                // The second row is the error that there is more than one.
                let plan = LogicalPlanBuilder::from(plan).limit(0, Some(2))?.build()?;
                LogicalPlan::Projection(Projection::try_new(numbered(values), Arc::new(plan))?)
            }
        };
        Ok(session_variable_plan(
            input,
            SessionVariableAction::Assign { names },
        ))
    }

    /// The row of the `values` of `variables`, which can all read the variables as they were.
    async fn session_variable_values(
        &self,
        values: Vec<spec::Expr>,
        variables: &[Arc<SessionVariable>],
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let schema: DFSchemaRef = Arc::new(DFSchema::empty());
        let mut row = Vec::with_capacity(values.len());
        for (value, variable) in values.into_iter().zip(variables) {
            row.push(match value {
                spec::Expr::DefaultColumnValue => variable.default().clone(),
                value => {
                    let value = self.resolve_expression(value, &schema, state).await?;
                    self.cast_to_session_variable(value, variable.field(), &schema)?
                }
            });
        }
        one_row(row)
    }

    fn cast_to_session_variable(
        &self,
        value: Expr,
        to: &FieldRef,
        schema: &DFSchemaRef,
    ) -> PlanResult<Expr> {
        // A variable declared with `DEFAULT NULL` alone has the type of NULL.
        if to.data_type() == &DataType::Null && value.get_type(schema)? == DataType::Null {
            return Ok(value);
        }
        let mode = SparkCastMode::new(self.config.ansi_mode);
        let value = self.cast_explicitly(value, to, mode, schema)?;
        // The literals of the plan are coerced later, which must not leave another type.
        if &value.get_type(schema)? == to.data_type() {
            Ok(value)
        } else {
            Ok(value.cast_to(to.data_type(), schema)?)
        }
    }
}

fn one_row(values: Vec<Expr>) -> PlanResult<LogicalPlan> {
    let row = LogicalPlan::EmptyRelation(EmptyRelation {
        produce_one_row: true,
        schema: Arc::new(DFSchema::empty()),
    });
    Ok(LogicalPlan::Projection(Projection::try_new(
        numbered(values),
        Arc::new(row),
    )?))
}

/// Names the values, two of which can be the same.
fn numbered(values: Vec<Expr>) -> Vec<Expr> {
    let values = values.into_iter().enumerate();
    values.map(|(i, x)| x.alias(format!("#{i}"))).collect()
}

fn session_variable_plan(input: LogicalPlan, action: SessionVariableAction) -> LogicalPlan {
    LogicalPlan::Extension(Extension {
        node: Arc::new(SessionVariableNode::new(Arc::new(input), action)),
    })
}
