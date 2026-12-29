use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, new_empty_array};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion_common::cast::{as_map_array, as_string_array};
use datafusion_common::{Result, ScalarValue, exec_err, internal_err, plan_err};
use datafusion_expr::function::Hint;
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature,
};
use datafusion_expr_common::signature::Volatility;

use crate::functions_utils::make_scalar_function;
use crate::scalar::text_format::{
    ReadMode, SchemaReader, TextFormats, find_option_ignore_case, has_variant, nullable,
    parse_ddl_schema,
};
use crate::scalar::xml::xml_reader::{XmlFormat, read_xml};

#[cfg(test)]
const DEFAULT_SESSION_TIMEZONE: &str = "UTC";

/// UDF implementation of `from_xml`, similar to Spark's `XmlToStructs`
/// Parses an XML string column into a struct column using a user-provided schema

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkFromXml {
    session_timezone: Arc<str>,
    signature: Signature,
}

impl SparkFromXml {
    pub const FROM_XML_NAME: &'static str = "from_xml";

    pub fn new(session_timezone: Arc<str>) -> Self {
        Self {
            session_timezone,
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }

    pub fn session_timezone(&self) -> &str {
        &self.session_timezone
    }
}

impl ScalarUDFImpl for SparkFromXml {
    fn name(&self) -> &str {
        Self::FROM_XML_NAME
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    /// Spark: `XmlToStructs.nullable = true`, unconditional.
    /// <https://github.com/apache/spark/blob/v4.2.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/xmlExpressions.scala#L70>
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let schema_str = match args.scalar_arguments.get(1) {
            Some(Some(
                ScalarValue::Utf8(Some(s))
                | ScalarValue::LargeUtf8(Some(s))
                | ScalarValue::Utf8View(Some(s)),
            )) => s.as_str(),
            _ => {
                return plan_err!(
                    "`{}` requires the schema argument to be a string literal",
                    Self::FROM_XML_NAME
                );
            }
        };
        let dt = parse_ddl_schema(schema_str, &self.session_timezone, SchemaReader::Xml)?;
        if has_variant(&dt) {
            return plan_err!("`from_xml` function doesn't support VARIANT fields yet");
        }
        check_schema(&dt)?;
        let dt = nullable(&dt);
        Ok(Arc::new(Field::new(self.name(), dt, true)))
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        match arg_types {
            [
                DataType::Null | DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8,
                DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8,
            ] => Ok(vec![DataType::Utf8, DataType::Utf8]),
            [
                DataType::Null | DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8,
                DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8,
                DataType::Map(_, _),
            ] => Ok(vec![DataType::Utf8, DataType::Utf8, arg_types[2].clone()]),
            _ => plan_err!(
                "`{}` requires 2 or 3 arguments: xml STRING, schema STRING, options MAP (optional), got {:?}",
                Self::FROM_XML_NAME,
                arg_types
            ),
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        // A filter can leave a batch without rows. Like Spark, return no rows without reading
        // the options, whose values are only checked once there is a row to parse.
        if args.number_rows == 0 {
            return Ok(ColumnarValue::Array(new_empty_array(args.return_type())));
        }
        let session_timezone = self.session_timezone.to_string();
        let ScalarFunctionArgs { args, .. } = args;
        // The schema and the options are read once, so they are not repeated for each row.
        make_scalar_function(
            move |inner_args| spark_from_xml_inner(inner_args, session_timezone.as_str()),
            vec![Hint::Pad, Hint::AcceptsSingular, Hint::AcceptsSingular],
        )(&args)
    }
}

/// Fails for a schema with a type that `from_xml` cannot read, as Spark does.
fn check_schema(data_type: &DataType) -> Result<()> {
    match data_type {
        DataType::Struct(fields) => fields
            .iter()
            .try_for_each(|field| check_schema(field.data_type())),
        DataType::List(field) => match field.data_type() {
            DataType::List(_) => plan_err!("`from_xml` cannot read an ARRAY of ARRAYs"),
            element => check_schema(element),
        },
        DataType::Map(field, _) => match field.data_type() {
            DataType::Struct(entry) if entry.len() == 2 => {
                if entry[0].data_type() != &DataType::Utf8 {
                    return plan_err!(
                        "`from_xml` can only read a MAP whose keys are STRING, not {}",
                        entry[0].data_type()
                    );
                }
                match entry[1].data_type() {
                    DataType::List(_) => {
                        plan_err!("`from_xml` cannot read a MAP whose values are ARRAYs")
                    }
                    value => check_schema(value),
                }
            }
            other => plan_err!("the entries of a map are a struct, not {other}"),
        },
        _ => Ok(()),
    }
}

fn spark_from_xml_inner(args: &[ArrayRef], session_timezone: &str) -> Result<ArrayRef> {
    let (documents, schema, options) = match args {
        [documents, schema] => (documents, schema, None),
        [documents, schema, options] => (documents, schema, Some(as_map_array(options)?)),
        _ => {
            return exec_err!(
                "`{}` requires 2 or 3 arguments, got {}",
                SparkFromXml::FROM_XML_NAME,
                args.len()
            );
        }
    };
    let Some(schema) = as_string_array(schema)?.iter().next().flatten() else {
        return exec_err!(
            "`{}` requires a non-empty schema string",
            SparkFromXml::FROM_XML_NAME
        );
    };
    let data_type = nullable(&parse_ddl_schema(
        schema,
        session_timezone,
        SchemaReader::Xml,
    )?);
    let timezone = options.and_then(|options| find_option_ignore_case(options, "timeZone"));
    read_xml(
        as_string_array(documents)?.iter(),
        &data_type,
        &XmlFormat::try_new(options)?,
        &TextFormats::try_new(options, timezone.as_deref().unwrap_or(session_timezone))?
            .or_date_format("yyyy-MM-dd"),
        &ReadMode::try_new(options, SparkFromXml::FROM_XML_NAME)?,
    )
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::arrow::array::{
        Array, BooleanArray, Float64Array, Int32Array, ListArray, StringArray, StructArray,
    };

    use super::*;

    fn run(xml: &str, schema: &str) -> Result<ArrayRef> {
        let xml_arr = Arc::new(StringArray::from(vec![Some(xml)])) as ArrayRef;
        let schema_arr = Arc::new(StringArray::from(vec![schema])) as ArrayRef;
        spark_from_xml_inner(&[xml_arr, schema_arr], DEFAULT_SESSION_TIMEZONE)
    }

    fn col(result: &ArrayRef, name: &str) -> ArrayRef {
        result
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap()
            .column_by_name(name)
            .unwrap()
            .clone()
    }

    #[test]
    fn test_primitives() -> Result<()> {
        let r = run("<p><a>1</a><b>0.8</b></p>", "a INT, b DOUBLE")?;
        assert_eq!(
            col(&r, "a")
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .value(0),
            1
        );
        assert!(
            (col(&r, "b")
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap()
                .value(0)
                - 0.8)
                .abs()
                < 1e-9
        );
        Ok(())
    }

    #[test]
    fn test_missing_tag_is_null() -> Result<()> {
        let r = run("<p><b>1</b></p>", "a INT, b INT")?;
        assert!(col(&r, "a").is_null(0));
        assert_eq!(
            col(&r, "b")
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .value(0),
            1
        );
        Ok(())
    }

    #[test]
    fn test_empty_tag_string_is_empty_string() -> Result<()> {
        let r = run("<p><a></a></p>", "a STRING")?;
        assert_eq!(
            col(&r, "a")
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0),
            ""
        );
        Ok(())
    }

    #[test]
    fn test_empty_tag_int_is_null() -> Result<()> {
        let r = run("<p><a></a></p>", "a INT")?;
        assert!(col(&r, "a").is_null(0));
        Ok(())
    }

    #[test]
    fn test_null_input_is_null_struct() -> Result<()> {
        let xml_arr = Arc::new(StringArray::from(vec![None::<&str>])) as ArrayRef;
        let schema_arr = Arc::new(StringArray::from(vec!["a INT"])) as ArrayRef;
        let r = spark_from_xml_inner(&[xml_arr, schema_arr], DEFAULT_SESSION_TIMEZONE)?;
        assert!(r.is_null(0));
        Ok(())
    }

    #[test]
    fn test_root_tag_ignored() -> Result<()> {
        for xml in &[
            "<ROW><a>1</a></ROW>",
            "<record><a>1</a></record>",
            "<p><a>1</a></p>",
        ] {
            let r = run(xml, "a INT")?;
            assert_eq!(
                col(&r, "a")
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .value(0),
                1
            );
        }
        Ok(())
    }

    #[test]
    fn test_xml_entities_unescaped() -> Result<()> {
        let r = run("<p><s>a &lt; b</s></p>", "s STRING")?;
        assert_eq!(
            col(&r, "s")
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0),
            "a < b"
        );
        Ok(())
    }

    #[test]
    fn test_attribute_prefix() -> Result<()> {
        let r = run(
            r#"<p id="99"><name>Alice</name></p>"#,
            "_id STRING, name STRING",
        )?;
        assert_eq!(
            col(&r, "_id")
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0),
            "99"
        );
        assert_eq!(
            col(&r, "name")
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0),
            "Alice"
        );
        Ok(())
    }

    #[test]
    fn test_repeated_tags_array() -> Result<()> {
        let r = run("<p><a>1</a><a>2</a><a>3</a></p>", "a ARRAY<INT>")?;
        let list = col(&r, "a")
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap()
            .value(0);
        let ints = list.as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!(ints.len(), 3);
        assert_eq!(ints.value(0), 1);
        assert_eq!(ints.value(1), 2);
        assert_eq!(ints.value(2), 3);
        Ok(())
    }

    #[test]
    fn test_nested_struct() -> Result<()> {
        let r = run(
            "<p><student><name>Bob</name><rank>1</rank></student></p>",
            "student STRUCT<name: STRING, rank: INT>",
        )?;
        let nested = col(&r, "student")
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap()
            .clone();
        let name = nested.column_by_name("name").unwrap();
        assert_eq!(
            name.as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0),
            "Bob"
        );
        Ok(())
    }

    #[test]
    fn test_boolean() -> Result<()> {
        let r = run("<p><flag>true</flag></p>", "flag BOOLEAN")?;
        assert!(
            col(&r, "flag")
                .as_any()
                .downcast_ref::<BooleanArray>()
                .unwrap()
                .value(0)
        );
        let r = run("<p><flag>false</flag></p>", "flag BOOLEAN")?;
        assert!(
            !col(&r, "flag")
                .as_any()
                .downcast_ref::<BooleanArray>()
                .unwrap()
                .value(0)
        );
        Ok(())
    }
}
