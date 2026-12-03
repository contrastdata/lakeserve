use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::error::Result;
use datafusion::functions_window::ntile::ntile_udwf;
use datafusion::logical_expr::function::{PartitionEvaluatorArgs, WindowUDFFieldArgs};
use datafusion::logical_expr::{
    PartitionEvaluator, Signature, Volatility, WindowUDF, WindowUDFImpl,
};
use datafusion::scalar::ScalarValue;
use datafusion_physical_expr::expressions::Literal;

pub fn spark_ntile_udwf() -> Arc<WindowUDF> {
    Arc::new(WindowUDF::from(SparkNtile::new()))
}

/// Spark argument validation for the DataFusion NTILE evaluator.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkNtile {
    signature: Signature,
}

impl SparkNtile {
    pub fn new() -> Self {
        Self {
            signature: Signature::uniform(
                1,
                vec![
                    DataType::UInt64,
                    DataType::UInt32,
                    DataType::UInt16,
                    DataType::UInt8,
                    DataType::Int64,
                    DataType::Int32,
                    DataType::Int16,
                    DataType::Int8,
                ],
                Volatility::Immutable,
            ),
        }
    }
}

impl Default for SparkNtile {
    fn default() -> Self {
        Self::new()
    }
}

impl WindowUDFImpl for SparkNtile {
    fn name(&self) -> &str {
        "ntile"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn partition_evaluator(
        &self,
        partition_evaluator_args: PartitionEvaluatorArgs,
    ) -> Result<Box<dyn PartitionEvaluator>> {
        let scalar_n = get_scalar_value_from_args(partition_evaluator_args.input_exprs(), 0)?
            .ok_or_else(|| {
                datafusion::error::DataFusionError::Execution(
                    "NTILE requires a positive integer".to_string(),
                )
            })?;

        if scalar_n.is_null() {
            return datafusion::common::exec_err!(
                "NTILE requires a positive integer, but found NULL"
            );
        }

        let n = get_integer_value(&scalar_n)?;
        if n <= 0 {
            return datafusion::common::exec_err!("NTILE requires a positive integer");
        }

        ntile_udwf().partition_evaluator_factory(partition_evaluator_args)
    }

    fn field(&self, field_args: WindowUDFFieldArgs) -> Result<FieldRef> {
        Ok(Field::new(field_args.name(), DataType::UInt64, false).into())
    }
}

/// The value of the input expression at `index`, if it is a literal.
fn get_scalar_value_from_args(
    input_exprs: &[Arc<dyn datafusion_physical_expr::PhysicalExpr>],
    index: usize,
) -> Result<Option<ScalarValue>> {
    if let Some(expr) = input_exprs.get(index)
        && let Some(literal) = expr.downcast_ref::<Literal>()
    {
        return Ok(Some(literal.value().clone()));
    }
    Ok(None)
}

/// The value of an integer `ScalarValue`.
fn get_integer_value(scalar: &ScalarValue) -> Result<i64> {
    match scalar {
        ScalarValue::Int8(Some(v)) => Ok(*v as i64),
        ScalarValue::Int16(Some(v)) => Ok(*v as i64),
        ScalarValue::Int32(Some(v)) => Ok(*v as i64),
        ScalarValue::Int64(Some(v)) => Ok(*v),
        ScalarValue::UInt8(Some(v)) => Ok(*v as i64),
        ScalarValue::UInt16(Some(v)) => Ok(*v as i64),
        ScalarValue::UInt32(Some(v)) => Ok(*v as i64),
        ScalarValue::UInt64(Some(v)) => {
            if *v > i64::MAX as u64 {
                datafusion::common::exec_err!("NTILE argument too large")
            } else {
                Ok(*v as i64)
            }
        }
        ScalarValue::Null => datafusion::common::exec_err!("NTILE requires a non-null integer"),
        _ => datafusion::common::exec_err!("NTILE requires an integer argument"),
    }
}
