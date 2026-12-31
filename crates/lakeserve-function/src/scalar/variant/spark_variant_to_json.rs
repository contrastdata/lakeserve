use std::fmt::Write;
use std::sync::Arc;

/// [Credit]: <https://github.com/datafusion-contrib/datafusion-variant/blob/51e0d4be62d7675e9b7b56ed1c0b0a10ae4a28d7/src/variant_to_json.rs>
use arrow_schema::DataType;
use datafusion::common::{exec_datafusion_err, exec_err};
use datafusion::error::Result;
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use datafusion::scalar::ScalarValue;
use lakeserve_common_datafusion::display::{spark_f32_to_string, spark_f64_to_string};
use parquet_variant::Variant;
use parquet_variant_compute::VariantArray;
use parquet_variant_json::VariantToJson;

use crate::error::invalid_arg_count_exec_err;
use crate::scalar::variant::utils::helper::{strip_trailing_zeros, try_field_as_variant_array};

/// Converts a variant ColumnarValue to a Utf8View JSON string representation.
/// This is the shared logic used by both `variant_to_json` and `to_json` (for variant inputs).
pub fn variant_to_json_columnar(arg: &ColumnarValue) -> Result<ColumnarValue> {
    match arg {
        ColumnarValue::Scalar(scalar) => match scalar {
            ScalarValue::Null => Ok(ColumnarValue::Scalar(ScalarValue::Utf8View(None))),
            ScalarValue::Struct(variant_array) => {
                let variant_array = VariantArray::try_new(variant_array.as_ref())?;
                if variant_array.is_empty() {
                    return exec_err!(
                        "Cannot convert empty VariantArray to JSON: the array must contain at least one element"
                    );
                }
                if variant_array.is_null(0) {
                    Ok(ColumnarValue::Scalar(ScalarValue::Utf8View(None)))
                } else {
                    let v = variant_array.value(0);
                    Ok(ColumnarValue::Scalar(ScalarValue::Utf8View(Some(
                        spark_variant_json(&v)?,
                    ))))
                }
            }
            _ => exec_err!("Unsupported data type: {}", scalar.data_type()),
        },
        ColumnarValue::Array(arr) => match arr.data_type() {
            DataType::Struct(_) => {
                let variant_array = VariantArray::try_new(arr.as_ref())?;
                let mut builder =
                    arrow::array::StringViewBuilder::with_capacity(variant_array.len());
                let mut json = String::new();
                for variant in variant_array.iter() {
                    match variant {
                        Some(variant) => {
                            json.clear();
                            write_spark_variant_json(&variant, &mut json)?;
                            builder.append_value(&json);
                        }
                        None => builder.append_null(),
                    }
                }
                Ok(ColumnarValue::Array(Arc::new(builder.finish())))
            }
            unsupported => exec_err!("Invalid data type: {unsupported}"),
        },
    }
}

/// Formats a variant as JSON the way Spark does: floating-point numbers as Java prints them and
/// decimals without the fraction's trailing zeros.
pub(super) fn spark_variant_json(variant: &Variant) -> Result<String> {
    let mut json = String::new();
    write_spark_variant_json(variant, &mut json)?;
    Ok(json)
}

fn write_spark_variant_json(variant: &Variant, json: &mut String) -> Result<()> {
    match variant {
        Variant::Null => json.push_str("null"),
        Variant::BooleanTrue => json.push_str("true"),
        Variant::BooleanFalse => json.push_str("false"),
        Variant::Int8(value) => write_integer(i64::from(*value), json),
        Variant::Int16(value) => write_integer(i64::from(*value), json),
        Variant::Int32(value) => write_integer(i64::from(*value), json),
        Variant::Int64(value) => write_integer(*value, json),
        Variant::String(value) => write_json_string(value, json)?,
        Variant::ShortString(value) => write_json_string(value, json)?,
        Variant::Float(value) => {
            let value_string = spark_f32_to_string(*value);
            if value.is_finite() {
                json.push_str(&value_string);
            } else {
                json.push('"');
                json.push_str(&value_string);
                json.push('"');
            }
        }
        Variant::Double(value) => {
            let value_string = spark_f64_to_string(*value);
            if value.is_finite() {
                json.push_str(&value_string);
            } else {
                json.push('"');
                json.push_str(&value_string);
                json.push('"');
            }
        }
        Variant::Decimal4(value) => write_decimal(value.integer().into(), value.scale(), json),
        Variant::Decimal8(value) => write_decimal(value.integer().into(), value.scale(), json),
        Variant::Decimal16(value) => write_decimal(value.integer(), value.scale(), json),
        Variant::Object(object) => {
            json.push('{');
            for (i, (key, value)) in object.iter().enumerate() {
                if i > 0 {
                    json.push(',');
                }
                write_json_string(key, json)?;
                json.push(':');
                write_spark_variant_json(&value, json)?;
            }
            json.push('}');
        }
        Variant::List(list) => {
            json.push('[');
            for (i, value) in list.iter().enumerate() {
                if i > 0 {
                    json.push(',');
                }
                write_spark_variant_json(&value, json)?;
            }
            json.push(']');
        }
        other => json.push_str(&other.to_json_string()?),
    }
    Ok(())
}

fn write_integer(value: i64, json: &mut String) {
    // Writing to a string does not fail.
    let _ = write!(json, "{value}");
}

fn write_json_string(value: &str, json: &mut String) -> Result<()> {
    if value
        .bytes()
        .any(|byte| byte < b' ' || matches!(byte, b'"' | b'\\'))
    {
        let escaped = serde_json::to_string(value)
            .map_err(|e| exec_datafusion_err!("JSON string encoding error: {e}"))?;
        json.push_str(&escaped);
    } else {
        json.push('"');
        json.push_str(value);
        json.push('"');
    }
    Ok(())
}

fn write_decimal(integer: i128, scale: u8, json: &mut String) {
    let (integer, scale) = strip_trailing_zeros(integer, scale);
    if integer < 0 {
        json.push('-');
    }
    let digits = integer.unsigned_abs().to_string();
    let scale = usize::from(scale);
    if scale == 0 {
        json.push_str(&digits);
    } else if digits.len() > scale {
        let (whole, fraction) = digits.split_at(digits.len() - scale);
        json.push_str(whole);
        json.push('.');
        json.push_str(fraction);
    } else {
        json.push_str("0.");
        json.push_str(&"0".repeat(scale - digits.len()));
        json.push_str(&digits);
    }
}

/// Returns a JSON string from a VariantArray
///
/// ## Arguments
/// - expr: a DataType::Struct expression that represents a VariantArray
/// - options: an optional MAP (not implemented; rejected at runtime)
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkVariantToJsonUdf {
    signature: Signature,
}

impl SparkVariantToJsonUdf {
    pub fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl Default for SparkVariantToJsonUdf {
    fn default() -> Self {
        Self::new()
    }
}

impl ScalarUDFImpl for SparkVariantToJsonUdf {
    fn name(&self) -> &str {
        "variant_to_json"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8View)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        // Spark: "If expr is a VARIANT, the options are ignored."
        // https://docs.databricks.com/en/sql/language-manual/functions/to_json.html

        let field = args
            .arg_fields
            .first()
            .ok_or_else(|| exec_datafusion_err!("missing argument field metadata"))?;

        try_field_as_variant_array(field.as_ref())?;

        variant_to_json_columnar(&args.args[0])
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        if arg_types.is_empty() || arg_types.len() > 2 {
            return Err(invalid_arg_count_exec_err(
                "variant_to_json",
                (1, 2),
                arg_types.len(),
            ));
        }

        // Accept the variant type as-is (it's a Struct with extension type)
        // If there's a second argument (options MAP), accept it as-is too
        Ok(arg_types.to_vec())
    }
}

#[cfg(test)]
mod tests {
    use arrow_schema::{Field, Fields};
    use parquet_variant_compute::{VariantArrayBuilder, VariantType};
    use serde_json::Value;

    use super::*;
    fn build_variant_array_from_json(value: &Value) -> Result<VariantArray> {
        use parquet_variant_json::JsonToVariant;

        let json_str = value.to_string();
        let mut builder = VariantArrayBuilder::new(1);
        builder.append_json(json_str.as_str())?;

        Ok(builder.build())
    }

    #[test]
    fn escapes_strings_and_keys() -> Result<()> {
        let expected = serde_json::json!({
            "a\"b": ["\\", "\n", "\u{1}", "é/\u{7f}", "", -7, 300, 70_000, i64::MIN],
        });
        let variants = build_variant_array_from_json(&expected)?;
        assert_eq!(
            spark_variant_json(&variants.value(0))?,
            expected.to_string()
        );
        Ok(())
    }

    #[test]
    fn test_scalar_primitive() -> Result<()> {
        let expected_json = serde_json::json!("norm");
        let input = build_variant_array_from_json(&expected_json)?;

        let variant_input = ScalarValue::Struct(Arc::new(input.into()));

        let udf = SparkVariantToJsonUdf::default();
        let return_field = Arc::new(Field::new("result", DataType::Utf8View, true));
        let arg_field = Arc::new(
            Field::new("input", DataType::Struct(Fields::empty()), true)
                .with_extension_type(VariantType),
        );

        let args = ScalarFunctionArgs {
            args: vec![ColumnarValue::Scalar(variant_input)],
            return_field,
            arg_fields: vec![arg_field],
            number_rows: Default::default(),
            config_options: Default::default(),
        };

        let result = udf.invoke_with_args(args)?;

        let ColumnarValue::Scalar(ScalarValue::Utf8View(Some(j))) = result else {
            return exec_err!("expected valid json string");
        };

        assert_eq!(j.as_str(), r#""norm""#);
        Ok(())
    }

    #[test]
    fn test_variant_to_json_udf_scalar_complex() -> Result<()> {
        let expected_json = serde_json::json!({
            "name": "norm",
            "age": 50,
            "list": [false, true, ()]
        });

        let input = build_variant_array_from_json(&expected_json)?;

        let variant_input = ScalarValue::Struct(Arc::new(input.into()));

        let udf = SparkVariantToJsonUdf::default();

        let return_field = Arc::new(Field::new("result", DataType::Utf8View, true));
        let arg_field = Arc::new(
            Field::new("input", DataType::Struct(Fields::empty()), true)
                .with_extension_type(VariantType),
        );

        let args = ScalarFunctionArgs {
            args: vec![ColumnarValue::Scalar(variant_input)],
            return_field,
            arg_fields: vec![arg_field],
            number_rows: Default::default(),
            config_options: Default::default(),
        };

        let result = udf.invoke_with_args(args)?;

        let ColumnarValue::Scalar(ScalarValue::Utf8View(Some(j))) = result else {
            return exec_err!("expected valid json string");
        };

        let json: Value = serde_json::from_str(j.as_str())
            .map_err(|e| exec_datafusion_err!("failed to parse json: {}", e))?;
        assert_eq!(json, expected_json);
        Ok(())
    }

    #[test]
    fn test_scalar_null_returns_null() -> Result<()> {
        let udf = SparkVariantToJsonUdf::default();
        let return_field = Arc::new(Field::new("result", DataType::Utf8View, true));
        let arg_field = Arc::new(
            Field::new("input", DataType::Struct(Fields::empty()), true)
                .with_extension_type(VariantType),
        );

        let args = ScalarFunctionArgs {
            args: vec![ColumnarValue::Scalar(ScalarValue::Null)],
            return_field,
            arg_fields: vec![arg_field],
            number_rows: Default::default(),
            config_options: Default::default(),
        };

        let result = udf.invoke_with_args(args)?;
        let ColumnarValue::Scalar(ScalarValue::Utf8View(None)) = result else {
            return exec_err!("expected NULL Utf8View");
        };
        Ok(())
    }

    #[test]
    fn test_columnar_with_nulls() -> Result<()> {
        use arrow::array::{Array, ArrayRef, StringViewArray, StructArray};
        use parquet_variant_json::JsonToVariant;

        let mut builder = VariantArrayBuilder::new(3);
        builder.append_json(r#"{"a":1}"#)?;
        builder.append_null();
        builder.append_json(r#""hello""#)?;
        let arr: StructArray = builder.build().into();

        let udf = SparkVariantToJsonUdf::default();
        let return_field = Arc::new(Field::new("result", DataType::Utf8View, true));
        let arg_field = Arc::new(
            Field::new("input", DataType::Struct(Fields::empty()), true)
                .with_extension_type(VariantType),
        );

        let args = ScalarFunctionArgs {
            args: vec![ColumnarValue::Array(Arc::new(arr) as ArrayRef)],
            return_field,
            arg_fields: vec![arg_field],
            number_rows: Default::default(),
            config_options: Default::default(),
        };

        let result = udf.invoke_with_args(args)?;
        let ColumnarValue::Array(arr) = result else {
            return exec_err!("expected Array");
        };
        let str_arr = arr
            .as_any()
            .downcast_ref::<StringViewArray>()
            .ok_or_else(|| exec_datafusion_err!("expected StringViewArray"))?;

        assert_eq!(str_arr.len(), 3);
        assert_eq!(str_arr.value(0), r#"{"a":1}"#);
        assert!(str_arr.is_null(1));
        assert_eq!(str_arr.value(2), r#""hello""#);
        Ok(())
    }

    #[test]
    fn nonfinite_numbers_are_quoted_json_strings() -> Result<()> {
        for (value, expected) in [
            (Variant::from(f64::INFINITY), "\"Infinity\""),
            (Variant::from(f64::NEG_INFINITY), "\"-Infinity\""),
            (Variant::from(f64::NAN), "\"NaN\""),
            (Variant::from(f32::INFINITY), "\"Infinity\""),
        ] {
            assert_eq!(spark_variant_json(&value)?, expected);
        }
        Ok(())
    }

    #[test]
    fn test_variant_numbers_print_as_spark_prints_them() -> Result<()> {
        use parquet_variant::{VariantBuilder, VariantDecimal4, VariantDecimal16};

        let mut builder = VariantBuilder::new();
        let mut list = builder.new_list();
        list.append_value(VariantDecimal4::try_new(150, 2)?);
        list.append_value(1.0e10);
        list.append_value(VariantDecimal16::try_new(12_345_678_901_234_567_890, 0)?);
        list.append_value(-0.0);
        list.append_value(VariantDecimal4::try_new(0, 1)?);
        list.append_value(VariantDecimal4::try_new(-12, 5)?);
        list.append_value(2.5_f32);
        list.finish();
        let (metadata, value) = builder.finish();
        let variant = Variant::try_new(&metadata, &value)?;
        assert_eq!(
            spark_variant_json(&variant)?,
            "[1.5,1.0E10,12345678901234567890,-0.0,0,-0.00012,2.5]"
        );
        Ok(())
    }
}
