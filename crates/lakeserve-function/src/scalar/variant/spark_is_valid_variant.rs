use std::sync::Arc;

use arrow::array::{Array, AsArray, BooleanArray, new_null_array};
use arrow::compute::cast;
use arrow_schema::DataType;
use datafusion::error::Result;
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use datafusion_common::utils::take_function_args;
use parquet_variant::Variant;
use parquet_variant_compute::VariantArray;

use crate::scalar::variant::utils::helper::try_field_as_variant_array;

/// Spark's `is_valid_variant`: whether the bytes of a variant can be read, and NULL for a NULL.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkIsValidVariant {
    signature: Signature,
}

impl Default for SparkIsValidVariant {
    fn default() -> Self {
        Self::new()
    }
}

impl SparkIsValidVariant {
    pub fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for SparkIsValidVariant {
    fn name(&self) -> &str {
        "is_valid_variant"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Boolean)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [field] = take_function_args(self.name(), &args.arg_fields)?;
        try_field_as_variant_array(field)?;
        let [variants] = take_function_args(self.name(), &args.args)?;
        let variants = variants.to_array(args.number_rows)?;
        if variants.data_type().is_null() {
            return Ok(ColumnarValue::Array(new_null_array(
                &DataType::Boolean,
                variants.len(),
            )));
        }
        let variants = VariantArray::try_new(variants.as_ref())?;
        let metadata = cast(variants.metadata_column(), &DataType::Binary)?;
        let values = cast(variants.value_column(), &DataType::Binary)?;
        let (metadata, values) = (metadata.as_binary::<i32>(), values.as_binary::<i32>());
        let valid: BooleanArray = (0..variants.len())
            .map(|row| {
                (!variants.is_null(row)).then(|| is_valid(metadata.value(row), values.value(row)))
            })
            .collect();
        Ok(ColumnarValue::Array(Arc::new(valid)))
    }
}

fn is_valid(metadata: &[u8], value: &[u8]) -> bool {
    Variant::try_new(metadata, value).is_ok_and(|variant| variant.with_full_validation().is_ok())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wrong_bytes_are_not_valid() {
        let metadata = [0x01, 0x00, 0x00];
        for (value, valid) in [
            (&[0x0c, 0x07][..], true),
            (&[0x0c], false),
            (&[], false),
            // An array of one element without its bytes.
            (&[0x03, 0x01, 0x00, 0x02], false),
        ] {
            assert_eq!(is_valid(&metadata, value), valid, "{value:?}");
        }
        assert!(!is_valid(&[], &[0x0c, 0x07]));
    }
}
