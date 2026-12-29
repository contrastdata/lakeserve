use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayAccessor, AsArray, BinaryBuilder};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion_common::{Result, ScalarValue, exec_err, internal_err, plan_err};
use datafusion_expr::{ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl};
use datafusion_expr_common::columnar_value::ColumnarValue;
use datafusion_expr_common::signature::{Signature, Volatility};

use crate::scalar::math::spark_unhex::unhex;
use crate::scalar::string::spark_base64::decode_strict_base64;

/// How `to_binary` reads a string.
#[derive(Debug, Clone, Copy)]
enum BinaryFormat {
    Hex,
    Utf8,
    Base64,
}

impl BinaryFormat {
    fn parse(format: &str) -> Option<Self> {
        match format.trim().to_lowercase().as_str() {
            "hex" => Some(Self::Hex),
            "utf-8" | "utf8" => Some(Self::Utf8),
            "base64" => Some(Self::Base64),
            _ => None,
        }
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkToBinary {
    signature: Signature,
}

impl Default for SparkToBinary {
    fn default() -> Self {
        Self::new()
    }
}

impl SparkToBinary {
    pub fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for SparkToBinary {
    fn name(&self) -> &str {
        "spark_to_binary"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Binary)
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        coerce("to_binary", arg_types)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        to_binary("to_binary", &args.args, false)
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkTryToBinary {
    signature: Signature,
}

impl Default for SparkTryToBinary {
    fn default() -> Self {
        Self::new()
    }
}

impl SparkTryToBinary {
    pub fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for SparkTryToBinary {
    fn name(&self) -> &str {
        "spark_try_to_binary"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    /// Spark: `TryToBinary` is `RuntimeReplaceable` over `TryEval`, whose
    /// `nullable = true` is unconditional.
    /// <https://github.com/apache/spark/blob/v4.2.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/TryEval.scala#L50>
    fn return_field_from_args(&self, _args: ReturnFieldArgs) -> Result<FieldRef> {
        Ok(Arc::new(Field::new(self.name(), DataType::Binary, true)))
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        coerce("try_to_binary", arg_types)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        to_binary("try_to_binary", &args.args, true)
    }
}

/// Spark casts the value to a string. Bytes stay as they are, so that they need no valid UTF-8.
fn coerce(name: &str, arg_types: &[DataType]) -> Result<Vec<DataType>> {
    let value = match arg_types {
        [value] | [value, _] => match value {
            DataType::Utf8View | DataType::LargeUtf8 => value.clone(),
            DataType::Binary | DataType::BinaryView | DataType::LargeBinary => DataType::Binary,
            _ => DataType::Utf8,
        },
        _ => {
            return plan_err!(
                "Spark `{name}` function requires 1 or 2 arguments, got {}",
                arg_types.len()
            );
        }
    };
    Ok(std::iter::once(value)
        .chain(arg_types.get(1).map(|_| DataType::Utf8))
        .collect())
}

fn to_binary(name: &str, args: &[ColumnarValue], safe: bool) -> Result<ColumnarValue> {
    let null = || Ok(ColumnarValue::Scalar(ScalarValue::Binary(None)));
    let (value, format) = match args {
        [value] => (value, BinaryFormat::Hex),
        [value, ColumnarValue::Scalar(format)] => {
            let Some(format) = format.try_as_str().flatten() else {
                return null();
            };
            match BinaryFormat::parse(format) {
                Some(format) => (value, format),
                None if safe => return null(),
                None => {
                    return exec_err!(
                        "Spark `{name}`: the format must be 'hex', 'utf-8', 'utf8' or 'base64', got '{format}'"
                    );
                }
            }
        }
        _ => return exec_err!("Spark `{name}`: the format must be a constant"),
    };
    let decode = match format {
        BinaryFormat::Utf8 => return value.cast_to(&DataType::Binary, None),
        BinaryFormat::Hex => unhex,
        BinaryFormat::Base64 => decode_strict_base64,
    };
    let text = match value.data_type() {
        DataType::Binary => &value.cast_to(&DataType::Utf8, None)?,
        _ => value,
    };
    strings_to_binary(text, |text| match decode(text) {
        None if !safe => exec_err!(
            "Spark `{name}`: the value '{text}' ('{format:?}') cannot be converted to BINARY because it is malformed"
        ),
        bytes => Ok(bytes),
    })
}

/// Applies `decode` to each string.
pub(crate) fn strings_to_binary(
    value: &ColumnarValue,
    decode: impl Fn(&str) -> Result<Option<Vec<u8>>>,
) -> Result<ColumnarValue> {
    fn array<'a>(
        strings: impl ArrayAccessor<Item = &'a str>,
        decode: impl Fn(&str) -> Result<Option<Vec<u8>>>,
    ) -> Result<ColumnarValue> {
        let mut builder = BinaryBuilder::with_capacity(strings.len(), 0);
        for i in 0..strings.len() {
            match strings.is_valid(i) {
                true => builder.append_option(decode(strings.value(i))?),
                false => builder.append_null(),
            }
        }
        Ok(ColumnarValue::Array(Arc::new(builder.finish())))
    }
    match value {
        ColumnarValue::Scalar(scalar) => {
            let bytes = match scalar.try_as_str().flatten() {
                Some(text) => decode(text)?,
                None => None,
            };
            Ok(ColumnarValue::Scalar(ScalarValue::Binary(bytes)))
        }
        ColumnarValue::Array(strings) => match strings.data_type() {
            DataType::Utf8 => array(strings.as_string::<i32>(), decode),
            DataType::LargeUtf8 => array(strings.as_string::<i64>(), decode),
            DataType::Utf8View => array(strings.as_string_view(), decode),
            other => internal_err!("expected strings, got {other}"),
        },
    }
}
