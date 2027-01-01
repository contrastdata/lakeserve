use arrow_schema::{DataType, FieldRef};
use datafusion::error::Result;
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use datafusion_common::plan_err;
use datafusion_common::utils::take_function_args;
use lakeserve_common::error_condition::condition_message;
use lakeserve_common_datafusion::type_name::spark_sql_type;
use lakeserve_common_datafusion::variant::is_variant_storage_field;

use super::to_variant::{to_variant, variant_field};
use crate::scalar::spark_cast_check::can_be_variant;

/// Converts a struct, an array or a map into a VARIANT.
///
/// `to_variant_object(named_struct('a', 1, 'b', 'hello'))` → variant containing `{"a":1,"b":"hello"}`
/// `to_variant_object(array(1, 2, 3))` → variant containing `[1,2,3]`
/// `to_variant_object(map('x', 1))` → variant containing `{"x":1}`
///
/// <https://spark.apache.org/docs/latest/api/sql/index.html#to_variant_object>
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkToVariantObjectUdf {
    signature: Signature,
}

impl SparkToVariantObjectUdf {
    pub fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl Default for SparkToVariantObjectUdf {
    fn default() -> Self {
        Self::new()
    }
}

impl ScalarUDFImpl for SparkToVariantObjectUdf {
    fn name(&self) -> &str {
        "to_variant_object"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(variant_field(self.name()).data_type().clone())
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let [field] = take_function_args(self.name(), args.arg_fields)?;
        if !field.data_type().is_nested()
            || is_variant_storage_field(field)
            || !can_be_variant(field, true)
        {
            let source = format!("\"{}\"", spark_sql_type(field));
            let parameters = [
                ("sqlExpr", "\"to_variant_object\""),
                ("srcType", source.as_str()),
                ("targetType", "\"VARIANT\""),
            ];
            return plan_err!(
                "{}",
                condition_message("DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION", &parameters)
            );
        }
        Ok(variant_field(self.name()))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [field] = take_function_args(self.name(), &args.arg_fields)?;
        let [values] = take_function_args(self.name(), &args.args)?;
        to_variant(values, field)
    }
}
