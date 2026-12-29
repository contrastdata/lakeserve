use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, ListBuilder, StringArray, StringBuilder};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion_common::utils::take_function_args;
use datafusion_common::{
    DataFusionError, Result, exec_datafusion_err, exec_err, internal_err, plan_err,
};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use xee_xpath::{DocumentHandle, Documents, Item, Queries, Query};

use crate::functions_utils::{StrMemo, make_scalar_function};

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct Xpath {
    signature: Signature,
}

impl Default for Xpath {
    fn default() -> Self {
        Self::new()
    }
}

impl Xpath {
    pub fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for Xpath {
    fn name(&self) -> &str {
        "xpath"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    /// Spark: `XPathExtract.nullable = true`, unconditional; `XPathList` inherits it and
    /// declares no `nullable` of its own.
    /// <https://github.com/apache/spark/blob/v4.2.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/xml/xpath.scala#L40>
    fn return_field_from_args(&self, _args: ReturnFieldArgs) -> Result<FieldRef> {
        Ok(Arc::new(Field::new(
            self.name(),
            DataType::List(Arc::new(Field::new_list_field(DataType::Utf8, true))),
            true,
        )))
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        if arg_types.len() != 2 {
            return plan_err!(
                "`xpath` function requires 2 arguments, got {}",
                arg_types.len()
            );
        }
        arg_types
            .iter()
            .map(|data_type| match data_type {
                DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8 | DataType::Null => {
                    Ok(DataType::Utf8)
                }
                other => {
                    plan_err!("The `xpath` function can only accept strings, but got {other:?}.")
                }
            })
            .collect()
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs { args, .. } = args;
        make_scalar_function(xpath_inner, vec![])(&args)
    }
}

fn xpath_inner(args: &[ArrayRef]) -> Result<ArrayRef> {
    let [xmls, paths] = take_function_args("xpath", args)?;
    let xmls = xmls.as_any().downcast_ref::<StringArray>().ok_or_else(|| {
        DataFusionError::Internal("xpath expected a string array for xml".to_string())
    })?;
    let paths = paths
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or_else(|| {
            DataFusionError::Internal("xpath expected a string array for path".to_string())
        })?;

    let mut queries = StrMemo::new();
    let mut builder = ListBuilder::new(StringBuilder::new());
    for (xml, path) in xmls.iter().zip(paths) {
        let (Some(xml), Some(path)) = (non_empty(xml), non_empty(path)) else {
            builder.append(false);
            continue;
        };
        // Compiling a path takes far longer than evaluating it.
        let query = queries.get_or_try_insert_ref(path, |path| {
            Queries::default()
                .sequence(path)
                .map_err(|error| exec_datafusion_err!("Invalid XPath '{path}': {error}"))
        })?;
        let (mut documents, document) = parse(xml)?;
        let value = query
            .execute(&mut documents, document)
            .map_err(|error| exec_datafusion_err!("Error loading expression '{path}': {error}"))?;
        for item in value.iter() {
            match item {
                Item::Node(node) => builder
                    .values()
                    .append_option(node_value(documents.xot(), node)),
                Item::Atomic(_) | Item::Function(_) => {
                    return exec_err!(
                        "Error loading expression '{path}': Cannot convert XPath result to a NodeList"
                    );
                }
            }
        }
        builder.append(true);
    }
    Ok(Arc::new(builder.finish()))
}

/// Spark returns NULL for an empty document or path.
pub(super) fn non_empty(text: Option<&str>) -> Option<&str> {
    text.filter(|text| !text.is_empty())
}

pub(super) fn parse(xml: &str) -> Result<(Documents, DocumentHandle)> {
    let mut documents = Documents::new();
    let document = documents
        .add_string_without_uri(xml)
        .map_err(|error| exec_datafusion_err!("Invalid XML document: {error}"))?;
    Ok((documents, document))
}

fn node_value(xot: &xot::Xot, node: xot::Node) -> Option<String> {
    match xot.value(node) {
        xot::Value::Document | xot::Value::Element(_) => None,
        xot::Value::Attribute(attribute) => Some(attribute.value().to_string()),
        xot::Value::Text(text) => Some(text.get().to_string()),
        xot::Value::Comment(comment) => Some(comment.get().to_string()),
        xot::Value::Namespace(namespace) => {
            Some(xot.namespace_str(namespace.namespace()).to_string())
        }
        xot::Value::ProcessingInstruction(instruction) => {
            Some(instruction.data().unwrap_or("").to_string())
        }
    }
}
