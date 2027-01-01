//! Functions whose bodies are SQL: `CREATE TEMPORARY FUNCTION f(x INT) RETURNS INT RETURN x + 1`.
//!
//! The body is resolved over a relation that has the parameters as its columns, so that its names
//! are found as anywhere else. The arguments then take the places of these columns. What is left
//! is an expression over the caller's columns, which the optimizer treats as one that the
//! statement had written out.

use std::cell::Cell;
use std::collections::HashMap;
use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Schema};
use datafusion::optimizer::utils::NamePreserver;
use datafusion_common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion_common::{DFSchema, DFSchemaRef, ExprSchema, Result, TableReference, plan_err};
use datafusion_expr::expr::{Exists, InSubquery};
use datafusion_expr::logical_plan::SubqueryAlias;
use datafusion_expr::{Expr, ExprSchemable, LogicalPlan, LogicalPlanBuilder, Subquery};
use lakeserve_catalog::command::CatalogCommand;
use lakeserve_common::spec;
use lakeserve_common_datafusion::catalog::FunctionStatus;
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;
use lakeserve_common_datafusion::session::plan::PlanService;
use lakeserve_function::scalar::explode::Explode;
use lakeserve_function::scalar::spark_cast::SparkCastMode;
use lakeserve_sql_analyzer::expression::from_ast_expression;
use lakeserve_sql_analyzer::parser::{parse_expression, parse_one_statement};
use lakeserve_sql_analyzer::statement::from_ast_statement;

use crate::error::{PlanError, PlanResult};
use crate::function::signature::{Parameter, arrange_arguments};
use crate::function::{
    get_built_in_table_function, is_built_in_function, is_built_in_generator_function,
};
use crate::resolver::PlanResolver;
use crate::resolver::expression::NamedExpr;
use crate::resolver::state::{PlanResolverState, SessionVariableUse};

/// What a function gives, with its parameters as columns.
enum Body {
    Value(Expr),
    /// A query gives the one value of a scalar function, or the rows of a table function.
    Query(LogicalPlan),
}

/// A function with its body resolved.
struct Resolved {
    /// The parameters as columns.
    parameters: DFSchemaRef,
    body: Body,
}

impl PlanResolver<'_> {
    pub(super) async fn resolve_create_temporary_function(
        &self,
        function: spec::SqlFunction,
        replace: bool,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let name = &function.name;
        let canonical_name = name.to_ascii_lowercase();
        if is_built_in_function(&canonical_name)
            || is_built_in_generator_function(&canonical_name)
            || get_built_in_table_function(&canonical_name).is_ok()
        {
            return Err(PlanError::analysis(match replace {
                true => format!(
                    "[USER_DEFINED_FUNCTIONS.CANNOT_REPLACE_NON_SQL_UDF_WITH_SQL_UDF] User defined function is invalid: Cannot replace the non-SQL function {name} with a SQL function."
                ),
                false => format!(
                    "[ROUTINE_ALREADY_EXISTS] Cannot create the routine `{name}` because a routine of that name already exists. Choose a different name, drop or replace the existing routine, or add the IF NOT EXISTS clause to tolerate a pre-existing routine."
                ),
            }));
        }
        check_parameters(&function)?;
        let resolved = self.resolve_sql_function(&function, state).await?;
        let status = self.sql_function_status(&function, &resolved, state)?;
        self.resolve_catalog_command(CatalogCommand::CreateTemporaryFunction {
            function,
            status,
            replace,
        })
    }

    /// The value of a call of `function` over `schema`.
    pub(super) async fn resolve_sql_function_call(
        &self,
        function: &spec::SqlFunction,
        arguments: Vec<spec::Expr>,
        named: Vec<(String, spec::Expr)>,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        if matches!(function.returns, spec::SqlFunctionReturns::Table(_)) {
            return Err(PlanError::analysis(format!(
                "[NOT_A_SCALAR_FUNCTION] `{0}` appears as a scalar expression here, but the function was defined as a table function. Please update the query to move the function call into the FROM clause, or redefine `{0}` as a scalar function instead.",
                function.name
            )));
        }
        let (names, arguments) = self
            .resolve_sql_function_arguments(function, arguments, named, schema, state)
            .await?;
        let resolved = self.resolve_sql_function(function, state).await?;
        let arguments = Arguments::new(&resolved.parameters, arguments, schema);
        let value = match resolved.body {
            Body::Value(value) => arguments.in_expr(value, false)?,
            Body::Query(plan) => {
                let plan = arguments.in_plan(plan)?;
                let value = self.scalar_subquery(plan, state)?;
                self.cast_returned(function, value, schema, state)?
            }
        };
        arguments.check(function)?;
        let service = self.ctx.extension::<PlanService>()?;
        let name = service.plan_formatter().function_to_string(
            &function.name,
            names.iter().map(String::as_str).collect(),
            false,
        )?;
        Ok(NamedExpr::new(vec![name], value))
    }

    /// The rows of a call of `function` in a `FROM` clause.
    pub(super) async fn resolve_sql_table_function(
        &self,
        function: &spec::SqlFunction,
        arguments: Vec<spec::Expr>,
        named: Vec<(String, spec::Expr)>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        if matches!(function.returns, spec::SqlFunctionReturns::Scalar(_)) {
            return Err(PlanError::analysis(format!(
                "[NOT_A_TABLE_FUNCTION] `{0}` appears as a table function here, but the function was defined as a scalar function. Please update the query to move the function call outside the FROM clause, or redefine `{0}` as a table function instead.",
                function.name
            )));
        }
        let schema = Arc::new(DFSchema::empty());
        let (_, arguments) = self
            .resolve_sql_function_arguments(function, arguments, named, &schema, state)
            .await?;
        let resolved = self.resolve_sql_function(function, state).await?;
        let arguments = Arguments::new(&resolved.parameters, arguments, &schema);
        let Body::Query(plan) = resolved.body else {
            return Err(PlanError::internal("a table function without a query"));
        };
        let plan = arguments.in_plan(plan)?;
        arguments.check(function)?;
        let name = TableReference::bare(function.name.as_str());
        let plan = LogicalPlan::SubqueryAlias(SubqueryAlias::try_new(Arc::new(plan), name)?);
        state.register_missing_input_boundary(&plan);
        Ok(plan)
    }

    /// The arguments of a call, one of its type for each parameter, and how those that the call
    /// gives are written.
    async fn resolve_sql_function_arguments(
        &self,
        function: &spec::SqlFunction,
        arguments: Vec<spec::Expr>,
        named: Vec<(String, spec::Expr)>,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<(Vec<String>, Vec<Expr>)> {
        let parameters = (function.parameters.iter())
            .map(|parameter| Parameter {
                name: parameter.name.as_str(),
                default: parameter.default.as_deref(),
            })
            .collect::<Vec<_>>();
        let required = (parameters.iter())
            .filter(|parameter| parameter.default.is_none())
            .count();
        let arguments = match named.is_empty() {
            true => arguments,
            false => {
                let default = |text: &&str| parsed_expression(text);
                arrange_arguments(&function.name, &parameters, arguments, named, default)?
            }
        };
        if arguments.len() < required || arguments.len() > parameters.len() {
            let expected = match required == parameters.len() {
                true => required.to_string(),
                false => {
                    let numbers = (required..=parameters.len()).map(|x| x.to_string());
                    format!("[{}]", numbers.collect::<Vec<_>>().join(", "))
                }
            };
            return Err(PlanError::analysis(format!(
                "[WRONG_NUM_ARGS.WITHOUT_SUGGESTION] The `{}` requires {expected} parameters but the actual number is {}.",
                function.name,
                arguments.len()
            )));
        }
        let (names, mut arguments) = self
            .resolve_expressions_and_names(arguments, schema, state)
            .await?;
        let empty: DFSchemaRef = Arc::new(DFSchema::empty());
        for parameter in &function.parameters[arguments.len()..] {
            let default = parsed_expression(parameter.default.as_deref().unwrap_or("NULL"))?;
            let mut scope = state.enter_own_scope();
            let default = self.resolve_expression(default, &empty, scope.state());
            arguments.push(default.await?);
        }
        let arguments = (arguments.into_iter().zip(&function.parameters))
            .map(|(argument, parameter)| {
                let data_type = self.resolve_data_type(&parameter.data_type, state)?;
                self.cast_for_function(argument, data_type, schema)
            })
            .collect::<PlanResult<Vec<_>>>()?;
        Ok((names, arguments))
    }

    /// Resolves the body of `function`, which sees its parameters and none of the names of the
    /// statement that calls it.
    async fn resolve_sql_function(
        &self,
        function: &spec::SqlFunction,
        state: &mut PlanResolverState,
    ) -> PlanResult<Resolved> {
        let name = function.name.to_ascii_lowercase();
        if state.sql_functions.contains(&name) {
            return Err(PlanError::unsupported(format!(
                "the function `{}` calls itself",
                function.name
            )));
        }
        if state.session_variables == SessionVariableUse::Refused {
            return Err(PlanError::analysis(format!(
                "[INVALID_TEMP_OBJ_REFERENCE] Cannot create the persistent object of the type VIEW because it references to the temporary object `{0}` of the type FUNCTION. Please make the temporary object `{0}` persistent, or make the persistent object temporary.",
                function.name
            )));
        }
        // Another function of the name can take its place without a change of any table.
        if let Some(inputs) = &mut state.inputs {
            inputs.others = true;
        }
        state.sql_functions.push(name);
        let resolved = {
            let mut scope = state.enter_own_scope();
            self.resolve_sql_function_body(function, scope.state())
                .await
        };
        state.sql_functions.pop();
        resolved
    }

    async fn resolve_sql_function_body(
        &self,
        function: &spec::SqlFunction,
        state: &mut PlanResolverState,
    ) -> PlanResult<Resolved> {
        let fields = (function.parameters.iter())
            .map(|parameter| {
                let data_type = self.resolve_data_type(&parameter.data_type, state)?;
                let name = state.register_field_name(&parameter.name);
                Ok(Field::new(name, data_type, true))
            })
            .collect::<PlanResult<Vec<_>>>()?;
        let parameters: DFSchemaRef = Arc::new(DFSchema::try_from_qualified_schema(
            TableReference::bare(function.name.as_str()),
            &Schema::new(fields),
        )?);
        let body = match &function.body {
            spec::SqlFunctionBody::Expression(text) => {
                let expr = parsed_expression(text)?;
                let value = self.resolve_expression(expr, &parameters, state).await?;
                check_value(&value, text)?;
                let value = self.cast_returned(function, value, &parameters, state)?;
                Body::Value(value)
            }
            spec::SqlFunctionBody::Query(text) => {
                let statement = from_ast_statement(parse_one_statement(text)?)?;
                let spec::Plan::Query(query) = statement else {
                    return Err(PlanError::invalid("the body of a function must be a query"));
                };
                let plan = {
                    let mut scope = state.enter_query_scope(Arc::clone(&parameters));
                    self.resolve_stored_query(query, scope.state()).await?
                };
                Body::Query(self.with_returned_columns(function, plan, state)?)
            }
        };
        Ok(Resolved { parameters, body })
    }

    /// `plan`, the query of `function`, with the columns that the function returns.
    fn with_returned_columns(
        &self,
        function: &spec::SqlFunction,
        plan: LogicalPlan,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let given = plan.schema().fields().len();
        let columns = match &function.returns {
            spec::SqlFunctionReturns::Scalar(_) if given != 1 => {
                return Err(PlanError::analysis(format!(
                    "[INVALID_SUBQUERY_EXPRESSION.SCALAR_SUBQUERY_RETURN_MORE_THAN_ONE_OUTPUT_COLUMN] Invalid subquery: Scalar subquery must return only one column, but got {given}."
                )));
            }
            spec::SqlFunctionReturns::Scalar(_) | spec::SqlFunctionReturns::Table(None) => {
                return Ok(plan);
            }
            spec::SqlFunctionReturns::Table(Some(columns)) => columns,
        };
        if given != columns.len() {
            return Err(PlanError::analysis(format!(
                "[USER_DEFINED_FUNCTIONS.RETURN_COLUMN_COUNT_MISMATCH] User defined function is invalid: The number of columns produced by the RETURN clause (num: `{given}`) does not match the number of column names specified by the RETURNS clause (num: `{}`) of {}.",
                columns.len(),
                function.name
            )));
        }
        let projection = (plan.schema().columns().into_iter().zip(columns))
            .map(|(column, (name, data_type))| {
                let data_type = self.resolve_data_type(data_type, state)?;
                let value =
                    self.cast_for_function(Expr::Column(column), data_type, plan.schema())?;
                Ok(value.alias(state.register_field_name(name)))
            })
            .collect::<PlanResult<Vec<_>>>()?;
        Ok(LogicalPlanBuilder::new(plan).project(projection)?.build()?)
    }

    /// `value`, which the body of `function` gives, as the type that the function returns.
    fn cast_returned(
        &self,
        function: &spec::SqlFunction,
        value: Expr,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<Expr> {
        match &function.returns {
            spec::SqlFunctionReturns::Scalar(Some(data_type)) => {
                let data_type = self.resolve_data_type(data_type, state)?;
                self.cast_for_function(value, data_type, schema)
            }
            _ => Ok(value),
        }
    }

    fn cast_for_function(
        &self,
        value: Expr,
        data_type: DataType,
        schema: &DFSchemaRef,
    ) -> PlanResult<Expr> {
        if value.get_type(schema)? == data_type {
            return Ok(value);
        }
        let to = Field::new("value", data_type, true);
        let mode = SparkCastMode::new(self.config.ansi_mode);
        self.cast_explicitly(value, &to, mode, schema)
    }

    /// What `DESCRIBE FUNCTION` and `SHOW FUNCTIONS` say of `function`.
    fn sql_function_status(
        &self,
        function: &spec::SqlFunction,
        resolved: &Resolved,
        state: &mut PlanResolverState,
    ) -> PlanResult<FunctionStatus> {
        let text = |data_type: &DataType| -> PlanResult<String> {
            Ok(self.sql_type(data_type)?.trim_matches('"').to_string())
        };
        let mut parameters = vec![];
        for (parameter, field) in (function.parameters.iter()).zip(resolved.parameters.fields()) {
            let mut written = format!("{} {}", parameter.name, text(field.data_type())?);
            if let Some(default) = &parameter.default {
                written.push_str(&format!(" DEFAULT {default}"));
            }
            if let Some(comment) = &parameter.comment {
                written.push_str(&format!(" COMMENT '{}'", comment.replace('\'', "\\'")));
            }
            parameters.push(written);
        }
        let returns = match (&function.returns, &resolved.body) {
            (spec::SqlFunctionReturns::Scalar(_), Body::Value(value)) => {
                text(&value.get_type(&resolved.parameters)?)?
            }
            (spec::SqlFunctionReturns::Scalar(Some(data_type)), _) => {
                text(&self.resolve_data_type(data_type, state)?)?
            }
            (spec::SqlFunctionReturns::Scalar(None), Body::Query(plan)) => {
                text(plan.schema().field(0).data_type())?
            }
            (spec::SqlFunctionReturns::Table(_), Body::Query(plan)) => {
                let names = Self::get_field_names(plan.schema(), state)?;
                let columns = (plan.schema().fields().iter().zip(names))
                    .map(|(field, name)| Ok(format!("{name} {}", text(field.data_type())?)))
                    .collect::<PlanResult<Vec<_>>>()?;
                format!("TABLE ({})", columns.join(", "))
            }
            (spec::SqlFunctionReturns::Table(_), Body::Value(_)) => {
                return Err(PlanError::internal("a table function without a query"));
            }
        };
        let signature = format!(
            "{}({}) RETURNS {returns}",
            function.name,
            parameters.join(", ")
        );
        let usage = match &function.comment {
            Some(comment) => format!("{signature} - {comment}"),
            None => signature.clone(),
        };
        Ok(FunctionStatus {
            signatures: vec![signature],
            usage: Some(usage),
            arguments: Some(format!("\n    Body:\n      {}\n", function.body.text())),
            ..FunctionStatus::temporary(function.name.clone())
        })
    }
}

fn parsed_expression(text: &str) -> PlanResult<spec::Expr> {
    Ok(from_ast_expression(parse_expression(text)?)?)
}

/// What is wrong with a function whatever its body says.
fn check_parameters(function: &spec::SqlFunction) -> PlanResult<()> {
    let name = &function.name;
    let mut seen: Vec<&spec::SqlFunctionParameter> = vec![];
    for parameter in &function.parameters {
        if (seen.iter()).any(|other| other.name.eq_ignore_ascii_case(&parameter.name)) {
            return Err(PlanError::analysis(format!(
                "[DUPLICATE_ROUTINE_PARAMETER_NAMES] Found duplicate name(s) in the parameter list of the user-defined routine {name}: `{}`.",
                parameter.name.to_ascii_lowercase()
            )));
        }
        if let Some(previous) = seen.last()
            && previous.default.is_some()
            && parameter.default.is_none()
        {
            return Err(PlanError::analysis(format!(
                "[USER_DEFINED_FUNCTIONS.NOT_A_VALID_DEFAULT_PARAMETER_POSITION] User defined function is invalid: In routine `{name}` parameter `{}` with DEFAULT must not be followed by parameter `{}` without DEFAULT.",
                previous.name, parameter.name
            )));
        }
        seen.push(parameter);
    }
    if matches!(function.returns, spec::SqlFunctionReturns::Table(_))
        && matches!(function.body, spec::SqlFunctionBody::Expression(_))
    {
        return Err(PlanError::analysis(format!(
            "[USER_DEFINED_FUNCTIONS.SQL_TABLE_UDF_BODY_MUST_BE_A_QUERY] User defined function is invalid: SQL table function {name} body must be a query."
        )));
    }
    Ok(())
}

/// Refuses what is not computed from one row in `value`, which the body `text` of a function gives.
fn check_value(value: &Expr, text: &str) -> PlanResult<()> {
    let is_complex = |expr: &Expr| match expr {
        Expr::AggregateFunction(_) | Expr::WindowFunction(_) => true,
        Expr::ScalarFunction(function) => function.func.inner().is::<Explode>(),
        _ => false,
    };
    if value.exists(|expr| Ok(is_complex(expr)))? {
        return Err(PlanError::analysis(format!(
            "[USER_DEFINED_FUNCTIONS.CANNOT_CONTAIN_COMPLEX_FUNCTIONS] User defined function is invalid: SQL scalar function cannot contain aggregate/window/generate functions: {text}"
        )));
    }
    Ok(())
}

/// How often a body uses a parameter.
#[derive(Default)]
struct Uses {
    count: Cell<usize>,
    in_subquery: Cell<bool>,
}

/// The arguments of a call, for the columns that the body of the function has for its parameters.
struct Arguments<'a> {
    values: HashMap<&'a str, (Expr, Uses)>,
    /// The columns that the arguments are over.
    schema: &'a DFSchema,
}

impl<'a> Arguments<'a> {
    fn new(parameters: &'a DFSchema, arguments: Vec<Expr>, schema: &'a DFSchema) -> Self {
        let names = parameters
            .fields()
            .iter()
            .map(|field| field.name().as_str());
        let values = arguments.into_iter().map(|value| (value, Uses::default()));
        Self {
            values: names.zip(values).collect(),
            schema,
        }
    }

    /// The argument for the column `name`, if that is a parameter.
    fn value(&self, name: &str, in_subquery: bool) -> Option<&Expr> {
        let (value, uses) = self.values.get(name)?;
        uses.count.set(uses.count.get() + 1);
        uses.in_subquery.set(uses.in_subquery.get() || in_subquery);
        Some(value)
    }

    fn in_expr(&self, expr: Expr, in_subquery: bool) -> Result<Expr> {
        expr.transform_up(|expr| {
            Ok(match expr {
                Expr::Column(column) => match self.value(&column.name, in_subquery) {
                    Some(value) => Transformed::yes(value.clone()),
                    None => Transformed::no(Expr::Column(column)),
                },
                Expr::OuterReferenceColumn(field, column) => {
                    match self.value(&column.name, in_subquery) {
                        Some(value) => Transformed::yes(self.as_outer_reference(value.clone())?),
                        None => Transformed::no(Expr::OuterReferenceColumn(field, column)),
                    }
                }
                Expr::ScalarSubquery(subquery) => {
                    Transformed::yes(Expr::ScalarSubquery(self.in_subquery(subquery)?))
                }
                Expr::Exists(exists) => Transformed::yes(Expr::Exists(Exists {
                    subquery: self.in_subquery(exists.subquery)?,
                    negated: exists.negated,
                })),
                Expr::InSubquery(test) => Transformed::yes(Expr::InSubquery(InSubquery {
                    subquery: self.in_subquery(test.subquery)?,
                    ..test
                })),
                expr => Transformed::no(expr),
            })
        })
        .data()
    }

    fn in_subquery(&self, subquery: Subquery) -> Result<Subquery> {
        let plan = self.in_plan(subquery.subquery.as_ref().clone())?;
        Ok(Subquery {
            outer_ref_columns: plan.all_out_ref_exprs(),
            subquery: Arc::new(plan),
            spans: subquery.spans,
        })
    }

    /// `plan`, which has the parameters as columns of the query around it.
    fn in_plan(&self, plan: LogicalPlan) -> Result<LogicalPlan> {
        let plan = plan.transform_up(|node| {
            if let LogicalPlan::Subquery(subquery) = node {
                return Ok(Transformed::yes(LogicalPlan::Subquery(Subquery {
                    outer_ref_columns: subquery.subquery.all_out_ref_exprs(),
                    ..subquery
                })));
            }
            let names = NamePreserver::new(&node);
            let node = node.map_expressions(|expr| {
                let name = names.save(&expr);
                let value = self.in_expr(expr.clone(), true)?;
                Ok(match value == expr {
                    true => Transformed::no(expr),
                    false => Transformed::yes(name.restore(value)),
                })
            })?;
            match node.transformed {
                true => node.map_data(LogicalPlan::recompute_schema),
                false => Ok(node),
            }
        });
        plan.data()
    }

    /// `value` as a subquery has it, to which the columns of the caller are those of the query
    /// around it.
    fn as_outer_reference(&self, value: Expr) -> Result<Expr> {
        value
            .transform_up(|expr| {
                Ok(match expr {
                    Expr::Column(column) => {
                        let field = self.schema.field_from_column(&column)?;
                        Transformed::yes(Expr::OuterReferenceColumn(Arc::clone(field), column))
                    }
                    Expr::AggregateFunction(_)
                    | Expr::WindowFunction(_)
                    | Expr::ScalarSubquery(_)
                    | Expr::Exists(_)
                    | Expr::InSubquery(_) => {
                        return plan_err!(
                            "[UNSUPPORTED_SQL_UDF_USAGE] a SQL function with a query cannot take an aggregate, a window function or a subquery as an argument; compute it in a subquery of the FROM clause"
                        );
                    }
                    expr => Transformed::no(expr),
                })
            })
            .data()
    }

    /// Refuses a call whose argument would be computed more than once with different values.
    fn check(&self, function: &spec::SqlFunction) -> PlanResult<()> {
        for (value, uses) in self.values.values() {
            if (uses.count.get() > 1 || uses.in_subquery.get()) && value.is_volatile() {
                return Err(PlanError::unsupported(format!(
                    "[UNSUPPORTED_SQL_UDF_USAGE] an argument of `{}` that is not deterministic, as the function uses it more than once; compute it in a subquery of the FROM clause",
                    function.name
                )));
            }
        }
        Ok(())
    }
}
