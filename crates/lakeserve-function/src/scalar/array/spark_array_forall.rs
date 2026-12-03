/// Spark-compatible `forall(array, predicate)` higher-order function.
///
/// Spark semantics (`ArrayForAll`, three-valued logic):
/// - array `NULL` → `NULL`
/// - some element makes the predicate `false` → `false` (short-circuit)
/// - else if some element makes the predicate `NULL` → `NULL`
/// - else (all `true`, **including the empty array**) → `true`
///
/// The predicate must return `BooleanType`. Like `exists`, the lambda takes
/// exactly **one** parameter (the element); no index parameter.
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion_common::Result;
use datafusion_expr::{
    ColumnarValue, HigherOrderFunctionArgs, HigherOrderReturnFieldArgs, HigherOrderSignature,
    HigherOrderUDFImpl, LambdaParametersProgress, ValueOrLambda,
};

use super::lambda_utils::{
    coerce_single_list_arg, invoke_boolean_reduce, list_element_field, value_lambda_pair,
    value_lambda_signature,
};

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkArrayForall {
    signature: HigherOrderSignature,
}

impl Default for SparkArrayForall {
    fn default() -> Self {
        Self::new()
    }
}

impl SparkArrayForall {
    pub fn new() -> Self {
        Self {
            signature: value_lambda_signature(),
        }
    }
}

impl HigherOrderUDFImpl for SparkArrayForall {
    fn name(&self) -> &str {
        "forall"
    }

    fn signature(&self) -> &HigherOrderSignature {
        &self.signature
    }

    fn lambda_parameters(
        &self,
        _step: usize,
        fields: &[ValueOrLambda<FieldRef, Option<FieldRef>>],
    ) -> Result<LambdaParametersProgress> {
        let (list, _lambda) = value_lambda_pair(self.name(), fields)?;
        let element = list_element_field(self.name(), list)?;
        Ok(LambdaParametersProgress::Complete(vec![vec![element]]))
    }

    fn return_field_from_args(&self, args: HigherOrderReturnFieldArgs) -> Result<FieldRef> {
        let (_list, _lambda) = value_lambda_pair(self.name(), args.arg_fields)?;
        // Boolean per row, nullable: three-valued logic can yield NULL even when
        // the input array column is not nullable.
        Ok(Arc::new(Field::new("", DataType::Boolean, true)))
    }

    fn invoke_with_args(&self, args: HigherOrderFunctionArgs) -> Result<ColumnarValue> {
        invoke_boolean_reduce(self.name(), &args, false)
    }

    fn coerce_value_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        coerce_single_list_arg(self.name(), arg_types)
    }
}
