use std::sync::Arc;

use arrow::datatypes::{DataType, Float64Type};
use datafusion_common::cast::as_float64_array;
use datafusion_common::{Result, ScalarValue, exec_err};
use datafusion_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, TypeSignature, Volatility,
};

/// `value`, with any NaN as the one NaN that sorts after all numbers, as Spark's does.
///
/// The NaN of an operation on numbers, such as `sqrt(-1)`, has its sign bit set on x86, and
/// Arrow's total order puts it before all numbers.
#[inline]
pub fn positive_nan(value: f64) -> f64 {
    if value.is_nan() { f64::NAN } else { value }
}

/// [`positive_nan`] of the results of a function that other crates implement.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkPositiveNan {
    signature: Signature,
}

impl Default for SparkPositiveNan {
    fn default() -> Self {
        Self::new()
    }
}

impl SparkPositiveNan {
    pub fn new() -> Self {
        Self {
            signature: Signature::new(
                TypeSignature::Exact(vec![DataType::Float64]),
                Volatility::Immutable,
            ),
        }
    }
}

impl ScalarUDFImpl for SparkPositiveNan {
    fn name(&self) -> &str {
        "spark_positive_nan"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Float64)
    }

    fn is_strict(&self) -> bool {
        true
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        match args.args.as_slice() {
            [ColumnarValue::Array(array)] => Ok(ColumnarValue::Array(Arc::new(
                as_float64_array(array)?.unary::<_, Float64Type>(positive_nan),
            ))),
            [ColumnarValue::Scalar(ScalarValue::Float64(value))] => Ok(ColumnarValue::Scalar(
                ScalarValue::Float64(value.map(positive_nan)),
            )),
            _ => exec_err!("spark_positive_nan expects one DOUBLE"),
        }
    }
}
