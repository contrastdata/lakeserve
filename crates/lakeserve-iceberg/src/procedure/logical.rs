use std::fmt::Formatter;
use std::sync::Arc;

use datafusion::common::{DFSchema, DFSchemaRef, Result, plan_err};
use datafusion_expr::{Expr, LogicalPlan, UserDefinedLogicalNodeCore};
use educe::Educe;
use lakeserve_source::lakeprocedure::LakeProcedureCall;
use serde::{Deserialize, Serialize};

use super::compute_table_stats::ComputeTableStatsPlan;
use super::rewrite_data_files::RewriteDataFilesOutput;
use super::table::ProcedureTable;

/// What a procedure with an input does with what its input computes.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Serialize, Deserialize)]
pub(crate) enum ProcedureInput {
    /// Writes and commits the statistics file of the sketches its input computed.
    ComputeTableStats(Box<ComputeTableStatsPlan>),
    /// Reports the rewrite of data files that its input wrote and committed.
    RewriteDataFiles(RewriteDataFilesOutput),
}

impl ProcedureInput {
    /// The procedure that takes this input.
    pub(crate) fn procedure(&self) -> &'static str {
        match self {
            Self::ComputeTableStats(_) => "compute_table_stats",
            Self::RewriteDataFiles(_) => "rewrite_data_files",
        }
    }
}

/// A bound Iceberg system procedure call.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Educe)]
#[educe(PartialOrd)]
pub(crate) struct IcebergProcedureNode {
    call: LakeProcedureCall,
    planned_table: Option<ProcedureTable>,
    input: Option<Arc<LogicalPlan>>,
    input_plan: Option<ProcedureInput>,
    #[educe(PartialOrd(ignore))]
    schema: DFSchemaRef,
}

impl IcebergProcedureNode {
    pub(super) fn try_new(
        call: LakeProcedureCall,
        planned_table: Option<ProcedureTable>,
    ) -> Result<Self> {
        call.validate()?;
        let schema = DFSchemaRef::new(DFSchema::try_from(call.invocation.procedure.schema())?);
        Ok(Self {
            call,
            planned_table,
            input: None,
            input_plan: None,
            schema,
        })
    }

    pub(super) fn try_new_with_input(
        call: LakeProcedureCall,
        input: LogicalPlan,
        input_plan: ProcedureInput,
    ) -> Result<Self> {
        call.validate()?;
        let schema = DFSchemaRef::new(DFSchema::try_from(call.invocation.procedure.schema())?);
        Ok(Self {
            call,
            planned_table: None,
            input: Some(Arc::new(input)),
            input_plan: Some(input_plan),
            schema,
        })
    }

    pub(crate) fn call(&self) -> &LakeProcedureCall {
        &self.call
    }

    pub(crate) fn planned_table(&self) -> Option<&ProcedureTable> {
        self.planned_table.as_ref()
    }

    pub(crate) fn input_plan(&self) -> Option<&ProcedureInput> {
        self.input_plan.as_ref()
    }
}

impl UserDefinedLogicalNodeCore for IcebergProcedureNode {
    fn name(&self) -> &str {
        "IcebergProcedure"
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        self.input.iter().map(AsRef::as_ref).collect()
    }

    fn schema(&self) -> &DFSchemaRef {
        &self.schema
    }

    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }

    fn fmt_for_explain(&self, f: &mut Formatter) -> std::fmt::Result {
        write!(
            f,
            "IcebergProcedure: procedure={}, invocation_id={}",
            self.call.invocation.procedure.name, self.call.invocation_id.0
        )
    }

    fn with_exprs_and_inputs(&self, exprs: Vec<Expr>, inputs: Vec<LogicalPlan>) -> Result<Self> {
        if !exprs.is_empty() {
            return plan_err!("IcebergProcedure does not accept expressions");
        }
        let input = match (&self.input, inputs.as_slice()) {
            (None, []) => None,
            (Some(_), [input]) => Some(Arc::new(input.clone())),
            _ => return plan_err!("IcebergProcedure input count does not match its operation"),
        };
        Ok(Self {
            call: self.call.clone(),
            planned_table: self.planned_table.clone(),
            input,
            input_plan: self.input_plan.clone(),
            schema: self.schema.clone(),
        })
    }
}
