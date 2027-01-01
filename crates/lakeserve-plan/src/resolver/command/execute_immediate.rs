use datafusion_expr::ExprSchemable;
use lakeserve_common::spec;
use lakeserve_common_datafusion::literal::LiteralEvaluator;
use lakeserve_common_datafusion::type_name::spark_type_to_string;
use lakeserve_sql_analyzer::parser::{parse_one_statement, rewrite_positional_parameter_markers};
use lakeserve_sql_analyzer::statement::from_ast_statement;

use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::state::PlanResolverState;
use crate::statement_text::statement_text;

impl PlanResolver<'_> {
    /// The statement that `EXECUTE IMMEDIATE` runs.
    pub(in crate::resolver) async fn statement_to_execute(
        &self,
        statement: spec::Expr,
        variables: Option<Vec<spec::ObjectName>>,
        arguments: Vec<spec::Expr>,
        state: &mut PlanResolverState,
    ) -> PlanResult<spec::Plan> {
        let text = self.evaluate_statement_text(statement, state).await?;
        let text = statement_text(self.ctx, &text)?;
        let (text, markers) = rewrite_positional_parameter_markers(&text)?;
        let plan = from_ast_statement(parse_one_statement(&text)?)?;
        let (positional_arguments, named_arguments) = if markers > 0 {
            let values = arguments
                .into_iter()
                .map(|argument| named_argument(argument).1);
            (values.collect(), vec![])
        } else {
            (vec![], named_arguments(arguments)?)
        };
        let with_parameters = |query, positional_arguments, named_arguments| {
            spec::QueryPlan::new(spec::QueryNode::WithParameters {
                input: Box::new(query),
                positional_arguments,
                named_arguments,
            })
        };
        Ok(match (plan, variables) {
            (spec::Plan::Query(query), None) => spec::Plan::Query(with_parameters(
                query,
                positional_arguments,
                named_arguments,
            )),
            (spec::Plan::Query(query), Some(names)) => {
                let query = with_parameters(query, positional_arguments, named_arguments);
                let values = spec::SessionVariableValues::Query(Box::new(query));
                let node = spec::CommandNode::SetSessionVariables { names, values };
                spec::Plan::Command(spec::CommandPlan::new(node))
            }
            (spec::Plan::Command(_), Some(_)) => {
                return Err(PlanError::AnalysisError(format!(
                    "[INVALID_STATEMENT_FOR_EXECUTE_INTO] The INTO clause of EXECUTE IMMEDIATE is only valid for queries but the given statement is not a query: {text}."
                )));
            }
            (spec::Plan::Command(command), None)
                if !positional_arguments.is_empty() || !named_arguments.is_empty() =>
            {
                let node = spec::CommandNode::WithParameters {
                    input: Box::new(command),
                    positional_arguments,
                    named_arguments,
                };
                spec::Plan::Command(spec::CommandPlan::new(node))
            }
            (command, None) => command,
        })
    }

    async fn evaluate_statement_text(
        &self,
        statement: spec::Expr,
        state: &mut PlanResolverState,
    ) -> PlanResult<String> {
        let schema = std::sync::Arc::new(datafusion_common::DFSchema::empty());
        let statement = self.resolve_expression(statement, &schema, state).await?;
        let data_type = statement.get_type(&schema)?;
        if !data_type.is_string() {
            return Err(PlanError::AnalysisError(format!(
                "[INVALID_EXPR_TYPE_FOR_QUERY_EXECUTE_IMMEDIATE] Expression type must be string type but got \"{}\".",
                spark_type_to_string(&data_type)?.to_uppercase()
            )));
        }
        let text = LiteralEvaluator::new()
            .evaluate(&statement)
            .map_err(|error| PlanError::invalid(error.to_string()))?;
        text.try_as_str().flatten().map(str::to_string).ok_or_else(|| {
            PlanError::AnalysisError(
                "[NULL_QUERY_STRING_EXECUTE_IMMEDIATE] Execute immediate requires a non-null variable as the query string."
                    .to_string(),
            )
        })
    }

    /// Fails for a command that keeps the text of its expressions or of its query, in which the
    /// parameters would have no values later.
    pub(in crate::resolver) fn check_command_with_parameters(
        command: &spec::CommandNode,
    ) -> PlanResult<()> {
        use spec::CommandNode as C;
        match command {
            C::InsertInto { .. }
            | C::InsertOverwriteDirectory { .. }
            | C::MergeInto(_)
            | C::Update { .. }
            | C::Delete { .. }
            | C::Explain { .. }
            | C::DescribeQuery { .. }
            | C::DeclareSessionVariables { .. }
            | C::SetSessionVariables { .. }
            | C::ExecuteImmediate { .. } => Ok(()),
            _ => Err(PlanError::unsupported(
                "parameters in a statement that is not a query, INSERT, UPDATE, DELETE, MERGE, EXPLAIN, DESCRIBE, or DECLARE or SET of a variable",
            )),
        }
    }
}

/// The name of an argument, if it has one, and its value.
fn named_argument(argument: spec::Expr) -> (Option<String>, spec::Expr) {
    match argument {
        spec::Expr::Alias { expr, name, .. } => (name.into_iter().next().map(String::from), *expr),
        argument => (None, argument),
    }
}

fn named_arguments(arguments: Vec<spec::Expr>) -> PlanResult<Vec<(String, spec::Expr)>> {
    let mut named = Vec::<(String, spec::Expr)>::with_capacity(arguments.len());
    let total = arguments.len();
    for argument in arguments {
        // Without markers, Spark does not look at the arguments.
        let (Some(name), value) = named_argument(argument) else {
            continue;
        };
        if named.iter().any(|(other, _)| *other == name) {
            return Err(PlanError::AnalysisError(format!(
                "[EXEC_IMMEDIATE_DUPLICATE_ARGUMENT_ALIASES] The USING clause of this EXECUTE IMMEDIATE command contained multiple arguments with same alias (`{name}`), which is invalid; please update the command to specify unique aliases and then try it again."
            )));
        }
        named.push((name, value));
    }
    if !named.is_empty() && named.len() < total {
        return Err(PlanError::AnalysisError(
            "[ALL_PARAMETERS_MUST_BE_NAMED] Using name parameterized queries requires all parameters to be named."
                .to_string(),
        ));
    }
    Ok(named)
}
