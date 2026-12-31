use std::fmt::{Display, Formatter};
use std::sync::Arc;

use datafusion::arrow::datatypes::{FieldRef, Schema};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::Expr;
use datafusion::physical_expr::{Distribution, EquivalenceProperties, Partitioning, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, PlanProperties,
};
use datafusion_common::{DataFusionError, Result, ScalarValue, exec_err, internal_err};
use futures::TryStreamExt;
use lakeserve_catalog::manager::CatalogManager;
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;
use lakeserve_common_datafusion::utils::items::ItemTaker;

/// What a statement does with the variables of the session, whose values are the columns of a row.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum SessionVariableAction {
    /// Declares a variable by each name, all with the value of the only column.
    Declare {
        names: Vec<String>,
        field: FieldRef,
        default: Box<Expr>,
        replace: bool,
    },
    /// Gives each variable the value of the column at its position.
    Assign { names: Vec<String> },
}

impl SessionVariableAction {
    pub fn name(&self) -> &'static str {
        match self {
            Self::Declare { .. } => "DeclareSessionVariables",
            Self::Assign { .. } => "SetSessionVariables",
        }
    }

    fn names(&self) -> &[String] {
        match self {
            Self::Declare { names, .. } | Self::Assign { names } => names,
        }
    }

    fn apply(&self, values: Vec<ScalarValue>, manager: &CatalogManager) -> Result<()> {
        let variables = manager.session_variables();
        match self {
            Self::Declare {
                names,
                field,
                default,
                replace,
            } => variables.declare(names, field, &values.one()?, default, *replace),
            Self::Assign { names } => variables.assign(names, values),
        }
        .map_err(|e| DataFusionError::Execution(e.to_string()))
    }
}

impl Display for SessionVariableAction {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.name(), self.names().join(", "))
    }
}

/// Gives variables of the session the values in the only row of its input, or nulls if that has no
/// rows.
#[derive(Debug, Clone)]
pub struct SessionVariableExec {
    input: Arc<dyn ExecutionPlan>,
    action: SessionVariableAction,
    properties: Arc<PlanProperties>,
}

impl SessionVariableExec {
    pub fn new(input: Arc<dyn ExecutionPlan>, action: SessionVariableAction) -> Self {
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::new(Schema::empty())),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Final,
            Boundedness::Bounded,
        ));
        Self {
            input,
            action,
            properties,
        }
    }
}

impl DisplayAs for SessionVariableExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        write!(f, "SessionVariableExec: {}", self.action)
    }
}

impl ExecutionPlan for SessionVariableExec {
    fn name(&self) -> &'static str {
        Self::static_name()
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn required_input_distribution(&self) -> Vec<Distribution> {
        vec![Distribution::SinglePartition]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    #[expect(deprecated)]
    fn replace_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        _options: datafusion::physical_plan::ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.with_new_children(children)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(Self::new(children.one()?, self.action.clone())))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        if partition != 0 || self.input.output_partitioning().partition_count() != 1 {
            return internal_err!("{} has one partition, as its input has", self.name());
        }
        let mut input = self.input.execute(0, context.clone())?;
        let action = self.action.clone();
        let stream = futures::stream::once(async move {
            let mut row = None;
            while let Some(batch) = input.try_next().await? {
                if batch.num_rows() > 1 || (batch.num_rows() == 1 && row.is_some()) {
                    return exec_err!("more than one row returned by a subquery used as a row");
                }
                if batch.num_rows() == 1 {
                    let columns = batch.columns().iter();
                    let values = columns.map(|column| ScalarValue::try_from_array(column, 0));
                    row = Some(values.collect::<Result<Vec<_>>>()?);
                }
            }
            let values = match row {
                Some(values) => values,
                None => {
                    let schema = input.schema();
                    let fields = schema.fields().iter();
                    let nulls = fields.map(|field| ScalarValue::try_new_null(field.data_type()));
                    nulls.collect::<Result<Vec<_>>>()?
                }
            };
            let manager = context.extension::<CatalogManager>()?;
            action.apply(values, manager.as_ref())
        });
        let stream = stream.try_filter_map(|()| async { Ok(None) });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            stream,
        )))
    }
}
