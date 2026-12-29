mod document;
mod query;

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

pub(super) use self::document::Document;
pub(super) use self::query::{Query, Value};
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
        let found = evaluate(&mut queries, xml, path, |value, document| match value {
            Value::Nodes(nodes) => {
                for node in nodes {
                    builder.values().append_option(document.node_value(node));
                }
                Ok(())
            }
            _ => exec_err!(
                "Error loading expression '{}': Cannot convert XPath result to a NodeList",
                path.unwrap_or_default()
            ),
        })?;
        builder.append(found.is_some());
    }
    Ok(Arc::new(builder.finish()))
}

/// What `read` makes of the value of the expression `path` for the document `xml`. As in Spark, it
/// is NULL where one of them is NULL or empty.
pub(super) fn evaluate<'p, T>(
    queries: &mut StrMemo<'p, Query>,
    xml: Option<&str>,
    path: Option<&'p str>,
    read: impl for<'d> FnOnce(Value<'d>, &'d Document<'_>) -> Result<T>,
) -> Result<Option<T>> {
    let (Some(xml), Some(path)) = (non_empty(xml), non_empty(path)) else {
        return Ok(None);
    };
    let query = queries.get_or_try_insert_ref(path, |path| {
        Query::compile(path)
            .map_err(|error| exec_datafusion_err!("Invalid XPath '{path}': {error}"))
    })?;
    let document = Document::parse(xml)?;
    read(query.evaluate(&document), &document).map(Some)
}

fn non_empty(text: Option<&str>) -> Option<&str> {
    text.filter(|text| !text.is_empty())
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::AsArray;
    use datafusion::arrow::datatypes::{Float32Type, Float64Type, Int16Type, Int32Type, Int64Type};
    use serde_json::{Value as Json, json};

    use super::*;
    use crate::scalar::xml::xpath_typed::{xpath_typed_inner, xpath_typed_name_to_kind};

    /// The value of the function `name` for one document, as JSON.
    fn call(name: &str, xml: &str, path: &str) -> Result<Json> {
        let argument = |text: &str| Arc::new(StringArray::from(vec![text])) as ArrayRef;
        let arguments = [argument(xml), argument(path)];
        let value = match name {
            "xpath" => xpath_inner(&arguments)?,
            _ => xpath_typed_inner(xpath_typed_name_to_kind(name)?, &arguments)?,
        };
        if value.is_null(0) {
            return Ok(Json::Null);
        }
        let number = |value: f64| match value.is_finite() {
            true => json!(value),
            false => json!(value.to_string().replace("inf", "Infinity")),
        };
        Ok(match value.data_type() {
            DataType::List(_) => json!(
                value
                    .as_list::<i32>()
                    .value(0)
                    .as_string::<i32>()
                    .iter()
                    .collect::<Vec<_>>()
            ),
            DataType::Utf8 => json!(value.as_string::<i32>().value(0)),
            DataType::Boolean => json!(value.as_boolean().value(0)),
            DataType::Int16 => json!(value.as_primitive::<Int16Type>().value(0)),
            DataType::Int32 => json!(value.as_primitive::<Int32Type>().value(0)),
            DataType::Int64 => json!(value.as_primitive::<Int64Type>().value(0)),
            DataType::Float32 => number(value.as_primitive::<Float32Type>().value(0).into()),
            _ => number(value.as_primitive::<Float64Type>().value(0)),
        })
    }

    /// The answers of Spark 4.3 for expressions of all kinds.
    #[test]
    fn answers_are_those_of_spark() -> Result<()> {
        let sets: Vec<Json> = serde_json::from_str(include_str!("spark_answers.json"))
            .map_err(|error| DataFusionError::External(Box::new(error)))?;
        let texts = |value: &Json| {
            let texts = value.as_array().into_iter().flatten();
            texts
                .filter_map(|text| text.as_str().map(str::to_string))
                .collect::<Vec<_>>()
        };
        let mut wrong = vec![];
        let mut count = 0;
        for set in &sets {
            for xml in texts(&set["malformed"]) {
                if call("xpath_string", &xml, "a").is_ok() {
                    wrong.push(format!("{xml:?} is not refused"));
                }
            }
            for (name, paths) in set["answers"].as_object().into_iter().flatten() {
                for (path, answers) in paths.as_object().into_iter().flatten() {
                    for (i, xml) in texts(&set["documents"]).iter().enumerate() {
                        let expected = answers.get(i).unwrap_or(answers);
                        let actual = call(name, xml, path);
                        // Spark's JSON has fewer digits of a float than its double.
                        let number = |value: &Json| match name.as_str() {
                            "xpath_float" => value.as_f64().map(|x| f64::from(x as f32)),
                            _ => value.as_f64(),
                        };
                        let is_same = match &actual {
                            Ok(actual) => {
                                actual == expected
                                    || (actual.is_number() && number(actual) == number(expected))
                            }
                            Err(_) => expected == "error",
                        };
                        count += 1;
                        if !is_same {
                            wrong.push(format!(
                                "{name} {path:?} of {xml:?}: {actual:?}, not {expected}"
                            ));
                        }
                    }
                }
            }
        }
        assert!(count > 5000, "{count}");
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
        Ok(())
    }

    #[test]
    fn expressions_and_entities_have_limits() {
        let nested = format!("{}1{}", "(".repeat(100_000), ")".repeat(100_000));
        let long = format!("1{}", "+1".repeat(100_000));
        let steps = format!("a{}", "/a".repeat(100_000));
        for path in [nested, long, steps] {
            assert!(call("xpath_string", "<a/>", &path).is_err());
        }
        let mut entities = "<!ENTITY e0 'x'>".to_string();
        for i in 1..30 {
            let last = i - 1;
            entities.push_str(&format!("<!ENTITY e{i} '&e{last};&e{last};'>"));
        }
        let laughs = |i| format!("<!DOCTYPE a [{entities}]><a>&e{i};</a>");
        assert_eq!(
            call("xpath_string", &laughs(3), "a").ok(),
            Some(json!("xxxxxxxx"))
        );
        assert!(call("xpath_string", &laughs(29), "a").is_err());
        let endless = "<!DOCTYPE a [<!ENTITY e '&e;'>]><a>&e;</a>";
        assert!(call("xpath_string", endless, "a").is_err());
        let many = format!(
            "<!DOCTYPE a [<!ENTITY e '{}'>]><a>{}</a>",
            "x".repeat(1_000_000),
            "<b>&e;</b>".repeat(20)
        );
        assert!(call("xpath_string", &many, "a").is_err());
        let file = "<!DOCTYPE a [<!ENTITY e SYSTEM 'file:///etc/passwd'>]><a>&e;</a>";
        assert!(call("xpath_string", file, "a").is_err());
    }

    #[test]
    fn deep_documents_do_not_overflow_the_stack() {
        let deep = format!("{}x{}", "<a>".repeat(100_000), "</a>".repeat(100_000));
        assert_eq!(
            call("xpath_string", &deep, "string(a/a/a)").ok(),
            Some(json!("x"))
        );
        assert_eq!(
            call("xpath_int", &deep, "count(//a)").ok(),
            Some(json!(100_000))
        );
    }
}
