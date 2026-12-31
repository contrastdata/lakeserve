//! The plan of a statement that gives variables of the session their values, and the function that
//! reads one when a query runs.

use std::fmt::Formatter;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, FieldRef};
use datafusion::common::{DFSchema, DFSchemaRef, Result};
use datafusion::logical_expr::{Expr, LogicalPlan, UserDefinedLogicalNodeCore};
use datafusion_common::{DataFusionError, internal_err};
use datafusion_expr::expr::FieldMetadata;
use datafusion_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use educe::Educe;
use lakeserve_catalog::session_variable::{SessionVariable, SessionVariables};
use lakeserve_common_datafusion::utils::items::ItemTaker;
use lakeserve_physical_plan::session_variable::SessionVariableAction;

/// Gives variables of the session the values in the only row of its input.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Educe)]
#[educe(PartialOrd)]
pub struct SessionVariableNode {
    input: Arc<LogicalPlan>,
    #[educe(PartialOrd(ignore))]
    action: SessionVariableAction,
    #[educe(PartialOrd(ignore))]
    schema: DFSchemaRef,
}

impl SessionVariableNode {
    pub fn new(input: Arc<LogicalPlan>, action: SessionVariableAction) -> Self {
        Self {
            input,
            action,
            schema: Arc::new(DFSchema::empty()),
        }
    }

    pub fn action(&self) -> &SessionVariableAction {
        &self.action
    }
}

impl UserDefinedLogicalNodeCore for SessionVariableNode {
    fn name(&self) -> &str {
        self.action.name()
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![&self.input]
    }

    fn schema(&self) -> &DFSchemaRef {
        &self.schema
    }

    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }

    fn fmt_for_explain(&self, f: &mut Formatter) -> std::fmt::Result {
        write!(f, "{}", self.action)
    }

    fn with_exprs_and_inputs(&self, exprs: Vec<Expr>, inputs: Vec<LogicalPlan>) -> Result<Self> {
        exprs.zero()?;
        Ok(Self {
            input: Arc::new(inputs.one()?),
            ..self.clone()
        })
    }

    fn necessary_children_exprs(&self, _output_columns: &[usize]) -> Option<Vec<Vec<usize>>> {
        // The variables take every column, though the statement returns none.
        Some(vec![(0..self.input.schema().fields().len()).collect()])
    }
}

/// The value of `variable` as an expression.
pub(crate) fn session_variable_value(variable: &SessionVariable) -> Expr {
    let metadata = variable.field().metadata();
    let metadata = (!metadata.is_empty()).then(|| FieldMetadata::from(metadata.clone()));
    Expr::Literal(variable.value().clone(), metadata)
}

/// Reads a variable of the session when the query runs. Temporary views have this in place of the
/// value that the variable had when they were created.
#[derive(Debug, Clone)]
pub(crate) struct ReadSessionVariable {
    variables: Arc<SessionVariables>,
    name: String,
    field: FieldRef,
    signature: Signature,
}

impl ReadSessionVariable {
    pub fn new(variables: Arc<SessionVariables>, variable: &SessionVariable) -> Self {
        Self {
            variables,
            name: variable.name().to_lowercase(),
            field: variable.field().clone(),
            signature: Signature::nullary(Volatility::Stable),
        }
    }

    fn read(&self) -> Result<Arc<SessionVariable>> {
        let variable = self
            .variables
            .get(&self.name)
            .map_err(|e| DataFusionError::Plan(e.to_string()))?;
        if variable.field().data_type() == self.field.data_type() {
            Ok(variable)
        } else {
            Err(DataFusionError::Plan(format!(
                "variable {} was declared again with another type",
                self.name
            )))
        }
    }
}

impl PartialEq for ReadSessionVariable {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.variables, &other.variables)
            && self.name == other.name
            && self.field == other.field
    }
}

impl Eq for ReadSessionVariable {}

impl Hash for ReadSessionVariable {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.name.hash(state);
        self.field.hash(state);
    }
}

impl ScalarUDFImpl for ReadSessionVariable {
    fn name(&self) -> &str {
        "session_variable"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!("{} returns a field", self.name())
    }

    fn return_field_from_args(&self, _args: ReturnFieldArgs) -> Result<FieldRef> {
        Ok(self.field.clone())
    }

    fn simplify(&self, _args: Vec<Expr>, _info: &SimplifyContext) -> Result<ExprSimplifyResult> {
        let variable = self.read()?;
        Ok(ExprSimplifyResult::Simplified(session_variable_value(
            &variable,
        )))
    }

    fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        Ok(ColumnarValue::Scalar(self.read()?.value().clone()))
    }
}
