use std::borrow::Cow;
use std::fmt::Debug;
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::catalog::{Session, TableFunctionImpl, TableProvider};
use datafusion::physical_plan::ExecutionPlan;
use datafusion_common::{Result, ScalarValue, exec_err, plan_datafusion_err, plan_err};
use datafusion_expr::{
    Expr, LogicalPlan, TableType, UserDefinedLogicalNodeCore, lit, logical_plan,
};
use lakeserve_common_datafusion::literal::LiteralEvaluator;
use lakeserve_function::scalar::spark_cast::{SparkCast, SparkCastMode};
use lakeserve_logical_plan::range::RangeNode;
use lakeserve_physical_plan::range::RangeExec;

#[derive(Debug)]
struct RangeTableProvider {
    node: Arc<RangeNode>,
}

#[tonic::async_trait]
impl TableProvider for RangeTableProvider {
    fn schema(&self) -> SchemaRef {
        self.node.schema().inner().clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn get_logical_plan(&self) -> Option<Cow<'_, LogicalPlan>> {
        Some(Cow::Owned(LogicalPlan::Extension(
            logical_plan::Extension {
                node: self.node.clone(),
            },
        )))
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&[usize]>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let schema = self.node.schema().inner().clone();
        let projection = projection
            .map(<[usize]>::to_vec)
            .unwrap_or_else(|| (0..schema.fields().len()).collect());
        Ok(Arc::new(RangeExec::try_new(
            self.node.range().clone(),
            self.node.num_partitions(),
            schema,
            projection,
        )?))
    }
}

pub struct RangeTableFunction {
    evaluator: LiteralEvaluator,
}

impl Debug for RangeTableFunction {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RangeTableFunction").finish()
    }
}

impl RangeTableFunction {
    pub fn new() -> Self {
        let evaluator = LiteralEvaluator::new();
        Self { evaluator }
    }

    /// The value of a constant argument, cast to BIGINT as Spark does.
    fn bigint(&self, argument: &Expr) -> Result<i64> {
        let value = self.evaluator.evaluate(argument)?;
        let from = value.data_type();
        if from.is_numeric() || from.is_string() {
            let cast = SparkCast::cast(lit(value), &from, &DataType::Int64, SparkCastMode::Fail)?;
            if let ScalarValue::Int64(Some(value)) = self.evaluator.evaluate(&cast)? {
                return Ok(value);
            }
        }
        plan_err!("[UNEXPECTED_INPUT_TYPE] range requires BIGINT arguments, not {argument}")
    }
}

impl TableFunctionImpl for RangeTableFunction {
    fn call(&self, args: &[Expr]) -> Result<Arc<dyn TableProvider>> {
        let args = args
            .iter()
            .map(|arg| self.bigint(arg))
            .collect::<Result<Vec<_>>>()?;
        let (start, end, step, num_partitions) = match args.as_slice() {
            [end] => (0, *end, 1, 1),
            [start, end] => (*start, *end, 1, 1),
            [start, end, step] => (*start, *end, *step, 1),
            [start, end, step, num_partitions] => (*start, *end, *step, *num_partitions),
            _ => {
                return exec_err!(
                    "expected 1 to 4 arguments for range, but got {}",
                    args.len()
                );
            }
        };
        let num_partitions = usize::try_from(num_partitions)
            .map_err(|_| plan_datafusion_err!("the number of partitions must be greater than 0"))?;
        let node = RangeNode::try_new("id".to_string(), start, end, step, num_partitions)?;
        Ok(Arc::new(RangeTableProvider {
            node: Arc::new(node),
        }))
    }
}
