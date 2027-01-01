use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BinaryArray, BinaryViewArray, LargeBinaryArray,
};
use datafusion::arrow::datatypes::DataType;
use datafusion::functions::unicode::reverse::ReverseFunc;
use datafusion_common::utils::take_function_args;
use datafusion_common::{Result, exec_err};
use datafusion_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility};
use datafusion_functions_nested::reverse::array_reverse_inner;

use crate::functions_nested_utils::make_scalar_function;

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkReverse {
    signature: Signature,
}

impl Default for SparkReverse {
    fn default() -> Self {
        Self::new()
    }
}

impl SparkReverse {
    pub fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for SparkReverse {
    fn name(&self) -> &str {
        "spark_reverse"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        Ok(arg_types[0].clone())
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if args.args.len() != 1 {
            return exec_err!("array_reverse needs one argument");
        }
        match args.args[0].data_type() {
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
                ReverseFunc::new().invoke_with_args(args)
            }
            DataType::Binary | DataType::LargeBinary | DataType::BinaryView => {
                make_scalar_function(reversed_bytes)(&args.args)
            }
            _ => make_scalar_function(array_reverse_inner)(&args.args),
        }
    }
}

/// The bytes of each value in the opposite order.
fn reversed_bytes(args: &[ArrayRef]) -> Result<ArrayRef> {
    fn reversed<'a>(
        values: impl Iterator<Item = Option<&'a [u8]>>,
    ) -> impl Iterator<Item = Option<Vec<u8>>> {
        values.map(|value| value.map(|bytes| bytes.iter().rev().copied().collect()))
    }

    let [values] = take_function_args("reverse", args)?;
    Ok(match values.data_type() {
        DataType::Binary => {
            Arc::new(reversed(values.as_binary::<i32>().iter()).collect::<BinaryArray>())
        }
        DataType::LargeBinary => {
            Arc::new(reversed(values.as_binary::<i64>().iter()).collect::<LargeBinaryArray>())
        }
        DataType::BinaryView => {
            Arc::new(reversed(values.as_binary_view().iter()).collect::<BinaryViewArray>())
        }
        other => return exec_err!("reverse of bytes takes BINARY, got {other}"),
    })
}
