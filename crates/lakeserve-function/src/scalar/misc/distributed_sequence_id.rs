use datafusion::arrow::datatypes::DataType;
use datafusion::common::{Result, exec_err};
use datafusion_expr::{ScalarFunctionArgs, ScalarUDFImpl};
use datafusion_expr_common::columnar_value::ColumnarValue;
use datafusion_expr_common::signature::{Signature, TypeSignature, Volatility};

/// `distributed_sequence_id(true)`: the number of a row, from 0, in the order of all rows. Pandas
/// on Spark makes the index of a DataFrame of it, and `zipWithIndex` calls it without an argument.
///
/// Like `monotonically_increasing_id`, this only marks a place, which the resolver replaces.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct DistributedSequenceId {
    signature: Signature,
}

impl Default for DistributedSequenceId {
    fn default() -> Self {
        Self::new()
    }
}

impl DistributedSequenceId {
    pub fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![TypeSignature::Nullary, TypeSignature::Any(1)],
                Volatility::Volatile,
            ),
        }
    }
}

impl ScalarUDFImpl for DistributedSequenceId {
    fn name(&self) -> &str {
        "distributed_sequence_id"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Int64)
    }

    fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        exec_err!("distributed_sequence_id() is not supported here")
    }
}
