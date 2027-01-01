use arrow::datatypes::{DataType, FieldRef};
use datafusion::error::Result;
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use datafusion_common::utils::take_function_args;

use super::to_variant::{to_variant, variant_field};

/// Implements `CAST(expr AS VARIANT)`, for the types that Spark casts to VARIANT.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkCastToVariant {
    signature: Signature,
}

impl SparkCastToVariant {
    pub fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl Default for SparkCastToVariant {
    fn default() -> Self {
        Self::new()
    }
}

impl ScalarUDFImpl for SparkCastToVariant {
    fn name(&self) -> &str {
        "spark_cast_to_variant"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(variant_field(self.name()).data_type().clone())
    }

    fn return_field_from_args(&self, _args: ReturnFieldArgs) -> Result<FieldRef> {
        Ok(variant_field(self.name()))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [field] = take_function_args(self.name(), &args.arg_fields)?;
        let [values] = take_function_args(self.name(), &args.args)?;
        to_variant(values, field)
    }
}
