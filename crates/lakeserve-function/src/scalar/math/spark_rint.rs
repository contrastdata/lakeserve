use std::sync::Arc;

use arrow::datatypes::{DataType, Float64Type};
use datafusion_common::cast::as_float64_array;
use datafusion_common::{Result, ScalarValue, exec_err};
use datafusion_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, TypeSignature, Volatility,
};

/// `rint`: the nearest integer, the even one of two as near, as Java's `Math.rint`. Unlike
/// `bround`, it keeps the sign of what rounds to zero.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkRint {
    signature: Signature,
}

impl Default for SparkRint {
    fn default() -> Self {
        Self::new()
    }
}

impl SparkRint {
    pub fn new() -> Self {
        Self {
            signature: Signature::new(
                TypeSignature::Exact(vec![DataType::Float64]),
                Volatility::Immutable,
            ),
        }
    }
}

impl ScalarUDFImpl for SparkRint {
    fn name(&self) -> &str {
        "spark_rint"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Float64)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        match args.args.as_slice() {
            [ColumnarValue::Array(array)] => Ok(ColumnarValue::Array(Arc::new(
                as_float64_array(array)?.unary::<_, Float64Type>(f64::round_ties_even),
            ))),
            [ColumnarValue::Scalar(ScalarValue::Float64(value))] => Ok(ColumnarValue::Scalar(
                ScalarValue::Float64(value.map(f64::round_ties_even)),
            )),
            _ => exec_err!("spark_rint expects one DOUBLE"),
        }
    }
}
