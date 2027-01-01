use std::sync::Arc;

use datafusion::arrow::array::{Array, AsArray, BinaryBuilder};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion_common::{Result, exec_err, plan_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use lakeserve_common::error_condition::condition_message;

use super::wkb_reader::{ByteOrder, in_byte_order};
use super::{spatial_argument, wkb_array};

/// Spark's `st_asbinary(shape[, endianness])`: the WKB of a shape, whose numbers are little-endian
/// unless the second argument says `XDR`.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct StAsBinary {
    signature: Signature,
}

impl Default for StAsBinary {
    fn default() -> Self {
        Self::new()
    }
}

impl StAsBinary {
    pub fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for StAsBinary {
    fn name(&self) -> &str {
        "st_asbinary"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Binary)
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        match arg_types {
            [shape] => Ok(vec![shape.clone()]),
            [shape, endianness] if endianness.is_string() || endianness.is_null() => {
                Ok(vec![shape.clone(), DataType::Utf8])
            }
            _ => plan_err!("`st_asbinary` takes a shape and a STRING, not {arg_types:?}"),
        }
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        if let Some(shape) = args.arg_fields.first() {
            spatial_argument(self.name(), shape)?;
        }
        let nullable = args.arg_fields.iter().any(|field| field.is_nullable());
        Ok(Arc::new(Field::new(
            self.name(),
            DataType::Binary,
            nullable,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let (shapes, endianness) = match args.args.as_slice() {
            [shapes] => (shapes, None),
            [shapes, endianness] => (shapes, Some(endianness.to_array(args.number_rows)?)),
            other => return exec_err!("`st_asbinary` got {} arguments", other.len()),
        };
        let shapes = wkb_array(shapes, args.number_rows)?;
        let endianness = endianness.as_ref().map(|array| array.as_string::<i32>());
        let mut output = BinaryBuilder::with_capacity(shapes.len(), shapes.value_data().len());
        for (row, shape) in shapes.iter().enumerate() {
            let order = match endianness {
                None => Some(ByteOrder::Little),
                Some(names) if names.is_null(row) => None,
                Some(names) => Some(byte_order(names.value(row))?),
            };
            let (Some(shape), Some(order)) = (shape, order) else {
                output.append_null();
                continue;
            };
            match in_byte_order(shape, order) {
                Ok(wkb) => output.append_value(wkb),
                Err(error) => return exec_err!("{}", error.condition()),
            }
        }
        Ok(ColumnarValue::Array(Arc::new(output.finish())))
    }
}

fn byte_order(name: &str) -> Result<ByteOrder> {
    match name.to_ascii_uppercase().as_str() {
        "NDR" => Ok(ByteOrder::Little),
        "XDR" => Ok(ByteOrder::Big),
        _ => exec_err!(
            "{}",
            condition_message("ST_INVALID_ENDIANNESS_VALUE", &[("endianness", name)])
        ),
    }
}
