use datafusion::arrow::array::Array;
use datafusion::arrow::datatypes::DataType;
use datafusion_common::cast::as_map_array;
use datafusion_common::{Result, ScalarValue, exec_err, plan_err};
use datafusion_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility};

use crate::scalar::text_format::{ReadMode, TextOptions};
use crate::scalar::xml::infer::{InferOptions, Inference, infer_rows};
use crate::scalar::xml::xml_reader::XmlFormat;
use crate::schema_inference::InferredType;

/// `schema_of_xml(xml[, options])`: the type of a document as DDL.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SchemaOfXml {
    signature: Signature,
}

impl Default for SchemaOfXml {
    fn default() -> Self {
        Self::new()
    }
}

impl SchemaOfXml {
    pub fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for SchemaOfXml {
    fn name(&self) -> &str {
        "schema_of_xml"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        match arg_types {
            [DataType::Null, ..] => plan_err!(
                "[DATATYPE_MISMATCH.UNEXPECTED_NULL] Cannot resolve \"schema_of_xml(NULL)\" due to data type mismatch: The xml must not be null. SQLSTATE: 42K09"
            ),
            [xml] if xml.is_string() => Ok(vec![DataType::Utf8]),
            [xml, options @ DataType::Map(_, _)] if xml.is_string() => {
                Ok(vec![DataType::Utf8, options.clone()])
            }
            _ => {
                plan_err!(
                    "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"schema_of_xml\" due to data type mismatch: It takes a \"STRING\" and a \"MAP\" of options, but got {arg_types:?}. SQLSTATE: 42K09"
                )
            }
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let (xml, options) = match args.args.as_slice() {
            [ColumnarValue::Scalar(ScalarValue::Utf8(Some(xml)))] => (xml, None),
            [
                ColumnarValue::Scalar(ScalarValue::Utf8(Some(xml))),
                ColumnarValue::Scalar(options),
            ] => (xml, Some(options.to_array()?)),
            _ => return exec_err!("`schema_of_xml` takes constants that are not NULL"),
        };
        let options = options.as_ref().map(|map| as_map_array(map)).transpose()?;
        let options = TextOptions::from_map(options.filter(|map| !map.is_null(0)));
        Ok(ColumnarValue::Scalar(ScalarValue::Utf8(Some(
            schema_of_xml(xml, &options)?,
        ))))
    }
}

fn schema_of_xml(xml: &str, options: &TextOptions) -> Result<String> {
    let inference = Inference {
        format: &XmlFormat::try_new(options)?,
        // Whether a text is a timestamp does not depend on the time zone of those without one.
        options: &InferOptions::try_new(options, "UTC")?,
    };
    let mut row = InferredType::Struct(vec![]);
    let mode = ReadMode::try_new(options, "schema_of_xml")?;
    infer_rows(&inference, xml, None, |t| row = t, &mode)?;
    Ok(row.ddl(false).unwrap_or_else(|| "STRUCT<>".to_string()))
}
