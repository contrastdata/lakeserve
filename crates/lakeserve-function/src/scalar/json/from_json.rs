use std::sync::Arc;

use datafusion::arrow::array::*;
use datafusion::arrow::datatypes::*;
use datafusion::error::Result;
use datafusion_common::{exec_err, internal_err, plan_err};
use datafusion_expr::function::Hint;
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature,
};
use datafusion_expr_common::signature::Volatility;

use crate::functions_nested_utils::*;
use crate::functions_utils::make_scalar_function;
use crate::scalar::json::json_reader::{Syntax, read_json};
use crate::scalar::text_format::{
    ReadMode, SchemaReader, TextFormats, TextOptions, has_variant, nullable, parse_schema,
    schema_literal,
};

/// Spark's `from_json`: parses a column of JSON strings with a schema into a Struct, Array,
/// or Map array.
///
/// Parameters:
/// - The first input is a `StringArray` containing JSON-formatted values.
/// - The second input is a schema specifying the target type, either as a DDL string
///   (e.g., "a INT, b DOUBLE") or as a typed literal (Struct/Map/List).
/// - Optionally, a third input as a `MapArray` containing parsing options (timestampFormat,
///   timestampNTZFormat, dateFormat, timeZone, mode, columnNameOfCorruptRecord and those of
///   [`Syntax`]).
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkFromJson {
    session_timezone: Arc<str>,
    signature: Signature,
}

impl SparkFromJson {
    pub const FROM_JSON_NAME: &'static str = "from_json";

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

impl ScalarUDFImpl for SparkFromJson {
    fn name(&self) -> &str {
        Self::FROM_JSON_NAME
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    /// Spark: `JsonToStructs.nullable = true`, unconditional.
    /// <https://github.com/apache/spark/blob/v4.2.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/jsonExpressions.scala#L273>
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let schema_str = schema_literal(args.scalar_arguments, SchemaReader::Json)?;
        let data_type = parse_schema(schema_str, &self.session_timezone, SchemaReader::Json)?;
        Ok(Arc::new(Field::new(
            self.name(),
            nullable(&data_type),
            true,
        )))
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
            move |inner_args| from_json_inner(inner_args, session_timezone.as_str()),
            vec![Hint::Pad, Hint::AcceptsSingular, Hint::AcceptsSingular],
        )(&args)
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        match arg_types {
            [
                DataType::Null | DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8,
                DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8,
            ] => Ok(vec![DataType::Utf8, arg_types[1].clone()]),
            [
                DataType::Null | DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8,
                DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8,
                DataType::Map(_, _),
            ] => Ok(vec![
                DataType::Utf8,
                arg_types[1].clone(),
                arg_types[2].clone(),
            ]),
            _ => plan_err!(
                "`{}` function requires 2 or 3 arguments, got {}",
                Self::FROM_JSON_NAME,
                arg_types.len()
            ),
        }
    }
}

/// Core implementation of the `from_json` function logic.
fn from_json_inner(args: &[ArrayRef], session_timezone: &str) -> Result<ArrayRef> {
    let (rows, schema, options) = match args {
        [rows, schema] => (rows, schema, None),
        [rows, schema, options] => (rows, schema, Some(downcast_arg!(options, MapArray))),
        _ => {
            return exec_err!(
                "`{}` function requires 2 or 3 arguments, got {}",
                SparkFromJson::FROM_JSON_NAME,
                args.len()
            );
        }
    };
    let rows: &StringArray = downcast_arg!(rows, StringArray);
    let schema: &StringArray = downcast_arg!(schema, StringArray);
    let schema = match schema.iter().next().flatten() {
        Some(schema) if !schema.trim().is_empty() => schema,
        _ => {
            return exec_err!(
                "`{}` function requires a schema string, got an empty or null string",
                SparkFromJson::FROM_JSON_NAME
            );
        }
    };
    let options = TextOptions::from_map(options);
    let formats = TextFormats::try_new(&options, session_timezone)?;
    let mode = ReadMode::try_new(&options, SparkFromJson::FROM_JSON_NAME)?;
    let syntax = Syntax::try_new(&options)?;
    let data_type = value_type(schema, session_timezone)?;
    match &data_type {
        DataType::Struct(_) | DataType::Map(_, _) | DataType::List(_) => {
            read_json(rows.iter(), &data_type, syntax, &formats, &mode)
        }
        other => exec_err!(
            "`{}` function doesn't support target schema type {other}",
            SparkFromJson::FROM_JSON_NAME
        ),
    }
}

/// The type of the values that `from_json` returns for a schema.
fn value_type(schema: &str, session_timezone: &str) -> Result<DataType> {
    let data_type = parse_schema(schema, session_timezone, SchemaReader::Json)?;
    if has_variant(&data_type) {
        return plan_err!(
            "`{}` function doesn't support VARIANT fields yet",
            SparkFromJson::FROM_JSON_NAME
        );
    }
    Ok(nullable(&data_type))
}

#[cfg(test)]
mod tests {
    use lakeserve_common_datafusion::variant::variant_metadata_field;

    use super::*;

    fn parse(schema: &str) -> Result<DataType> {
        parse_schema(schema, "UTC", SchemaReader::Json)
    }

    #[test]
    fn test_parse_simple_spark_json_schema_string() -> Result<()> {
        let data_type = parse(r#""integer""#)?;
        assert_eq!(data_type, DataType::Int32);
        Ok(())
    }

    #[test]
    fn test_parse_struct_spark_json_schema_string() -> Result<()> {
        let schema = r#"{
            "type":"struct",
            "fields":[
                {"name":"a","type":"integer","nullable":true,"metadata":{}},
                {"name":"b","type":"string","nullable":false,"metadata":{}}
            ]
        }"#;

        let data_type = parse(schema)?;
        assert_eq!(
            data_type,
            DataType::Struct(Fields::from(vec![
                Arc::new(Field::new("a", DataType::Int32, true)),
                Arc::new(Field::new("b", DataType::Utf8, false)),
            ]))
        );
        Ok(())
    }

    #[test]
    fn test_parse_array_spark_json_schema_string() -> Result<()> {
        let schema = r#"{"type":"array","elementType":"integer","containsNull":true}"#;

        let data_type = parse(schema)?;
        assert_eq!(
            data_type,
            DataType::List(Arc::new(Field::new("item", DataType::Int32, true)))
        );
        Ok(())
    }

    #[test]
    fn test_parse_map_spark_json_schema_string() -> Result<()> {
        let schema = r#"{
            "type":"map",
            "keyType":"string",
            "valueType":"integer",
            "valueContainsNull":true
        }"#;

        let data_type = parse(schema)?;
        assert_eq!(
            data_type,
            DataType::Map(
                Arc::new(Field::new(
                    "entries",
                    DataType::Struct(Fields::from(vec![
                        Arc::new(Field::new("key", DataType::Utf8, false)),
                        Arc::new(Field::new("value", DataType::Int32, true)),
                    ])),
                    false,
                )),
                false,
            )
        );
        Ok(())
    }

    #[test]
    fn test_parse_decimal_spark_json_schema_string() -> Result<()> {
        let simple_decimal = parse(r#""decimal(10,2)""#)?;
        assert_eq!(simple_decimal, DataType::Decimal128(10, 2));

        let struct_schema = r#"{
            "type":"struct",
            "fields":[
                {"name":"amount","type":"decimal(12,4)","nullable":false,"metadata":{}}
            ]
        }"#;
        let struct_decimal = parse(struct_schema)?;
        assert_eq!(
            struct_decimal,
            DataType::Struct(Fields::from(vec![Arc::new(Field::new(
                "amount",
                DataType::Decimal128(12, 4),
                false,
            ))]))
        );
        Ok(())
    }

    #[test]
    fn test_parse_bare_decimal_json_schema_string() -> Result<()> {
        let dt = parse(r#""decimal""#)?;
        assert_eq!(dt, DataType::Decimal128(10, 0));
        Ok(())
    }

    #[test]
    fn test_parse_invalid_decimal_precision_json_schema() {
        // precision > 38 should fail validation
        let result = parse(r#""decimal(50,2)""#);
        assert!(result.is_err());
    }

    #[test]
    fn test_parse_parameterized_spark_json_type_strings() -> Result<()> {
        assert_eq!(parse(r#""decimal(10, 2)""#)?, DataType::Decimal128(10, 2));
        assert_eq!(parse(r#""time""#)?, DataType::Time64(TimeUnit::Microsecond));
        assert_eq!(parse(r#""time(0)""#)?, DataType::Time32(TimeUnit::Second));
        assert_eq!(
            parse(r#""time(3)""#)?,
            DataType::Time32(TimeUnit::Millisecond)
        );
        assert_eq!(
            parse(r#""time(6)""#)?,
            DataType::Time64(TimeUnit::Microsecond)
        );
        assert_eq!(
            parse(r#""time(9)""#)?,
            DataType::Time64(TimeUnit::Nanosecond)
        );
        assert_eq!(parse(r#""char(10)""#)?, DataType::Utf8);
        assert_eq!(parse(r#""varchar(20)""#)?, DataType::Utf8);
        Ok(())
    }

    #[test]
    fn test_parse_interval_spark_json_type_strings() -> Result<()> {
        assert_eq!(
            parse(r#""interval""#)?,
            DataType::Interval(IntervalUnit::MonthDayNano)
        );
        assert_eq!(
            parse(r#""interval year""#)?,
            DataType::Interval(IntervalUnit::YearMonth)
        );
        assert_eq!(
            parse(r#""interval year to month""#)?,
            DataType::Interval(IntervalUnit::YearMonth)
        );
        assert_eq!(
            parse(r#""interval day""#)?,
            DataType::Duration(TimeUnit::Microsecond)
        );
        assert_eq!(
            parse(r#""interval day to second""#)?,
            DataType::Duration(TimeUnit::Microsecond)
        );
        Ok(())
    }

    #[test]
    fn test_parse_variant_and_geospatial_spark_json_type_strings() -> Result<()> {
        assert_eq!(
            parse(r#""variant""#)?,
            DataType::Struct(Fields::from(vec![
                Arc::new(variant_metadata_field(DataType::Binary, false)),
                Arc::new(Field::new("value", DataType::Binary, false)),
            ]))
        );
        assert_eq!(parse(r#""geometry(4326)""#)?, DataType::Binary);
        assert_eq!(parse(r#""geometry(ANY)""#)?, DataType::Binary);
        assert_eq!(parse(r#""geography(4326, spherical)""#)?, DataType::Binary);
        assert_eq!(parse(r#""geography(ANY, spherical)""#)?, DataType::Binary);
        Ok(())
    }

    #[test]
    fn test_parse_udt_spark_json_schema_uses_sql_type() -> Result<()> {
        let schema = r#"{
            "type":"udt",
            "pyClass":"example.PointUDT",
            "serializedClass":"abc",
            "sqlType":{
                "type":"struct",
                "fields":[
                    {"name":"x","type":"double","nullable":false,"metadata":{}},
                    {"name":"y","type":"double","nullable":false,"metadata":{}}
                ]
            }
        }"#;
        assert_eq!(
            parse(schema)?,
            DataType::Struct(Fields::from(vec![
                Arc::new(Field::new("x", DataType::Float64, false)),
                Arc::new(Field::new("y", DataType::Float64, false)),
            ]))
        );
        Ok(())
    }

    #[test]
    fn test_parse_all_simple_json_types() -> Result<()> {
        assert_eq!(parse(r#""null""#)?, DataType::Null);
        assert_eq!(parse(r#""boolean""#)?, DataType::Boolean);
        assert_eq!(parse(r#""byte""#)?, DataType::Int8);
        assert_eq!(parse(r#""tinyint""#)?, DataType::Int8);
        assert_eq!(parse(r#""short""#)?, DataType::Int16);
        assert_eq!(parse(r#""smallint""#)?, DataType::Int16);
        assert_eq!(parse(r#""int""#)?, DataType::Int32);
        assert_eq!(parse(r#""long""#)?, DataType::Int64);
        assert_eq!(parse(r#""bigint""#)?, DataType::Int64);
        assert_eq!(parse(r#""float""#)?, DataType::Float32);
        assert_eq!(parse(r#""double""#)?, DataType::Float64);
        assert_eq!(parse(r#""string""#)?, DataType::Utf8);
        assert_eq!(parse(r#""binary""#)?, DataType::Binary);
        assert_eq!(parse(r#""date""#)?, DataType::Date32);
        assert_eq!(
            parse(r#""timestamp_ntz""#)?,
            DataType::Timestamp(TimeUnit::Microsecond, None)
        );
        Ok(())
    }

    #[test]
    fn test_parse_timestamp_json_respects_timezone() -> Result<()> {
        let dt = parse_schema(r#""timestamp""#, "America/New_York", SchemaReader::Json)?;
        assert_eq!(
            dt,
            DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("America/New_York")))
        );

        let dt2 = parse_schema(r#""timestamp_ltz""#, "Europe/London", SchemaReader::Json)?;
        assert_eq!(
            dt2,
            DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("Europe/London")))
        );
        Ok(())
    }

    #[test]
    fn test_parse_unsupported_json_type_errors() {
        let result = parse(r#""unsupported_type""#);
        assert!(result.is_err());
        let err_msg = result
            .as_ref()
            .err()
            .map(|e| e.to_string())
            .unwrap_or_default();
        assert!(
            err_msg.contains("[INVALID_JSON_DATA_TYPE]"),
            "unexpected error message: {err_msg}"
        );
    }

    #[test]
    fn test_parse_invalid_json_schema_errors() {
        let result = parse(r#"{"type":"struct""#);
        assert!(result.is_err());
    }

    #[test]
    fn test_parse_nested_struct_json_schema() -> Result<()> {
        let schema = r#"{
            "type":"struct",
            "fields":[{
                "name":"outer",
                "type":{
                    "type":"struct",
                    "fields":[
                        {"name":"inner","type":"integer","nullable":true,"metadata":{}}
                    ]
                },
                "nullable":true,
                "metadata":{}
            }]
        }"#;
        let dt = parse(schema)?;
        assert_eq!(
            dt,
            DataType::Struct(Fields::from(vec![Arc::new(Field::new(
                "outer",
                DataType::Struct(Fields::from(vec![Arc::new(Field::new(
                    "inner",
                    DataType::Int32,
                    true,
                ))])),
                true,
            ))]))
        );
        Ok(())
    }

    #[test]
    fn test_parse_schema_fallback() -> Result<()> {
        // DDL-style schemas should still work
        let dt = parse("a INT, b DOUBLE")?;
        assert_eq!(
            dt,
            DataType::Struct(Fields::from(vec![
                Arc::new(Field::new("a", DataType::Int32, true)),
                Arc::new(Field::new("b", DataType::Float64, true)),
            ]))
        );
        Ok(())
    }

    #[test]
    fn test_parse_ddl_array_schema() -> Result<()> {
        let dt = parse("ARRAY<INT>")?;
        assert!(matches!(dt, DataType::List(_)));
        Ok(())
    }

    #[test]
    fn test_parse_ddl_map_schema() -> Result<()> {
        let dt = parse("MAP<STRING, INT>")?;
        assert!(matches!(dt, DataType::Map(_, _)));
        Ok(())
    }
}
