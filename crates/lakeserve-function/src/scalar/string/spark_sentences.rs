use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, ListArray, ListBuilder, StringBuilder};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion_common::Result;
use datafusion_expr::{ScalarFunctionArgs, ScalarUDFImpl};
use datafusion_expr_common::columnar_value::ColumnarValue;
use datafusion_expr_common::signature::{Signature, TypeSignature, Volatility};

use super::java_break;
use crate::error::generic_internal_err;

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkSentences {
    signature: Signature,
}

impl Default for SparkSentences {
    fn default() -> Self {
        Self::new()
    }
}

impl SparkSentences {
    pub const NAME: &'static str = "sentences";

    pub fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![
                    TypeSignature::String(1),
                    TypeSignature::String(2),
                    TypeSignature::String(3),
                ],
                Volatility::Immutable,
            ),
        }
    }
}

impl ScalarUDFImpl for SparkSentences {
    fn name(&self) -> &str {
        Self::NAME
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::List(Arc::new(Field::new_list_field(
            DataType::List(Arc::new(Field::new_list_field(DataType::Utf8, true))),
            true,
        ))))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs { args, .. } = args;
        // Java breaks most languages alike, whatever the language and country arguments say.
        let arr = match &args[0] {
            ColumnarValue::Array(arr) => arr.clone(),
            ColumnarValue::Scalar(scalar) => scalar.to_array()?,
        };
        let result = sentences_inner(&arr)?;
        let is_scalar = matches!(&args[0], ColumnarValue::Scalar(_));
        if is_scalar {
            let scalar = datafusion_common::ScalarValue::try_from_array(&result, 0)?;
            Ok(ColumnarValue::Scalar(scalar))
        } else {
            Ok(ColumnarValue::Array(result))
        }
    }
}

fn sentences_inner(arr: &ArrayRef) -> Result<ArrayRef> {
    // Normalize to Utf8 to support Utf8, LargeUtf8, and Utf8View inputs.
    let utf8_arr = cast(arr, &DataType::Utf8)?;
    let string_arr = utf8_arr.as_string_opt::<i32>().ok_or_else(|| {
        generic_internal_err(
            SparkSentences::NAME,
            "Could not downcast argument to Utf8 string array",
        )
    })?;

    let inner_builder = ListBuilder::new(StringBuilder::new());
    let mut builder = ListBuilder::new(inner_builder);

    let len = utf8_arr.len();
    for i in 0..len {
        if utf8_arr.is_null(i) {
            builder.append_null();
        } else {
            let text = string_arr.value(i);
            let inner = builder.values();
            for sentence in java_break::sentences(text) {
                for word in java_break::words(sentence) {
                    inner.values().append_value(word);
                }
                inner.append(true);
            }
            builder.append(true);
        }
    }
    let array: ListArray = builder.finish();
    Ok(Arc::new(array))
}
