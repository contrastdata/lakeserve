use std::collections::HashSet;
use std::sync::Arc;

use datafusion::arrow::array::*;
use datafusion::arrow::datatypes::*;
use datafusion::error::{DataFusionError, Result};
use datafusion_common::{exec_err, plan_err};
use datafusion_expr::function::Hint;
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature,
};
use datafusion_expr_common::signature::Volatility;
use lakeserve_common::spec;
use lakeserve_sql_analyzer::data_type::from_ast_data_type;
use lakeserve_sql_analyzer::parser as lakeserve_parser;

use crate::functions_nested_utils::*;
use crate::functions_utils::make_scalar_function;
use crate::scalar::csv::csv_reader::{CsvFormat, read_csv};
use crate::scalar::csv::options::{
    CsvFunction, find_option, reject_null_entries, validate_options,
};
use crate::scalar::text_format::{
    ReadMode, SchemaReader, TextFormats, schema_literal, spec_to_arrow_data_type,
};

const DEFAULT_SESSION_TIMEZONE: &str = "UTC";

/// Spark's `from_csv`: parses a column of CSV entries with a schema string into a `StructArray`.
///
/// Arguments:
/// - a `StringArray` of the CSV-formatted values;
/// - a `StringArray` of the schema, in SQL types (e.g., "name STRING, age INT");
/// - optionally, a `MapArray` of parsing options, such as "sep" for a separator other than a
///   comma.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkFromCSV {
    session_timezone: Arc<str>,
    signature: Signature,
}

impl SparkFromCSV {
    pub const FROM_CSV_NAME: &'static str = "from_csv";

    /// `session_timezone` is the Spark session timezone (e.g. `"UTC"`, `"Asia/Shanghai"`).
    /// It is used to interpret bare `TIMESTAMP` (LTZ) strings that carry no explicit offset.
    pub fn new(session_timezone: Arc<str>) -> Self {
        Self {
            session_timezone,
            // The CSV values, the schema string and optionally a map of options.
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }

    pub fn session_timezone(&self) -> &str {
        &self.session_timezone
    }
}

impl ScalarUDFImpl for SparkFromCSV {
    fn name(&self) -> &str {
        Self::FROM_CSV_NAME
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    /// The return type depends on the schema argument, so only
    /// `return_field_from_args` can determine it.
    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Struct(Fields::empty()))
    }

    /// The struct type of the schema string argument.
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let schema_str = schema_literal(args.scalar_arguments, SchemaReader::Csv)?;
        let dt = DataType::Struct(parse_fields(schema_str, &self.session_timezone)?);
        Ok(Arc::new(Field::new(self.name(), dt, true)))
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
            move |inner_args| spark_from_csv_inner(inner_args, session_timezone.as_str()),
            vec![Hint::Pad, Hint::AcceptsSingular, Hint::AcceptsSingular],
        )(&args)
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        match arg_types {
            [
                DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8,
                DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8,
            ] => Ok(vec![DataType::Utf8, DataType::Utf8]),
            [
                DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8,
                DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8,
                DataType::Map(_, _),
            ] => Ok(vec![DataType::Utf8, DataType::Utf8, arg_types[2].clone()]),
            _ => plan_err!(
                "`{}` function requires 2 or 3 arguments, got {}",
                Self::FROM_CSV_NAME,
                arg_types.len()
            ),
        }
    }
}

/// Parses CSV lines into a `StructArray` of the schema, given as the second argument. The third is
/// a map of options.
fn spark_from_csv_inner(args: &[ArrayRef], session_timezone: &str) -> Result<ArrayRef> {
    let (lines, schema, options) = match args {
        [lines, schema] => (lines, schema, None),
        [lines, schema, options] => (lines, schema, Some(downcast_arg!(options, MapArray))),
        _ => {
            return exec_err!(
                "`{}` function requires 2 or 3 arguments, got {}",
                SparkFromCSV::FROM_CSV_NAME,
                args.len()
            );
        }
    };
    let lines: &StringArray = downcast_arg!(lines, StringArray);
    let schema: &StringArray = downcast_arg!(schema, StringArray);
    let Some(schema) = schema.iter().next().flatten() else {
        return exec_err!(
            "`{}` function requires a schema string, got an empty string",
            SparkFromCSV::FROM_CSV_NAME
        );
    };
    let data_type = DataType::Struct(parse_fields(schema, session_timezone)?);

    // Spark validates option values lazily, inside the non-null evaluation path, so a bad option
    // is not seen when every input row is NULL. A structurally invalid map (a NULL key or value)
    // is still rejected eagerly, because Spark fails that during map conversion.
    if let Some(options) = options {
        reject_null_entries(options, CsvFunction::From)?;
    }
    if lines.null_count() == lines.len() {
        return Ok(new_null_array(&data_type, lines.len()));
    }
    if let Some(options) = options {
        validate_options(options, CsvFunction::From)?;
    }
    let timezone = options.and_then(|options| find_option(options, "timeZone"));
    read_csv(
        lines.iter(),
        &data_type,
        &CsvFormat::try_new(options)?,
        &TextFormats::try_new(options, timezone.unwrap_or(session_timezone))?,
        &ReadMode::try_new(options, SparkFromCSV::FROM_CSV_NAME)?,
    )
}

/// Parses a schema string such as "name STRING, age INT" (or `STRUCT<...>`) into Arrow `Fields`.
///
/// # Errors
/// Returns an error if the schema string is invalid, such as if it contains
/// duplicate field names or uses an unsupported field type syntax.
fn parse_fields(schema: &str, session_timezone: &str) -> Result<Fields> {
    let schema = schema.trim();
    let type_str = if schema
        .get(..6)
        .is_some_and(|p| p.eq_ignore_ascii_case("struct"))
        && schema.get(6..).is_some_and(|p| p.starts_with('<'))
        && schema.ends_with('>')
    {
        schema.to_string()
    } else {
        // Schema string is a list of fields. Wrap it into `STRUCT<...>`.
        format!("STRUCT<{schema}>")
    };

    let ast = lakeserve_parser::parse_data_type(&type_str)
        .map_err(|e| DataFusionError::Plan(format!("Failed to parse schema '{schema}': {e}")))?;
    let spec_dt = from_ast_data_type(ast)
        .map_err(|e| DataFusionError::Plan(format!("Failed to analyze schema '{schema}': {e}")))?;
    let spec::DataType::Struct { fields } = spec_dt else {
        return Err(DataFusionError::Plan(format!(
            "Expected STRUCT schema, got: {spec_dt:?}"
        )));
    };

    let mut out: Vec<Arc<Field>> = Vec::with_capacity(fields.len());
    let mut seen: HashSet<String> = HashSet::with_capacity(fields.len());
    for f in fields.iter() {
        let name = f.name.clone();
        if !seen.insert(name.clone()) {
            return Err(DataFusionError::Plan(format!(
                "Duplicate field name '{name}'"
            )));
        }
        let dt = spec_to_arrow_data_type(&f.data_type, session_timezone, SchemaReader::Csv)?;
        // Any value can be missing, so Spark ignores that a schema declares it without NULLs.
        out.push(Arc::new(Field::new(name, dt, true)));
    }
    Ok(Fields::from(out))
}

/// Parses a raw SQL type string into an Arrow `DataType`.
pub fn parse_data_type(raw: &str) -> Result<DataType> {
    parse_data_type_with_session_timezone(raw, DEFAULT_SESSION_TIMEZONE)
}

fn parse_data_type_with_session_timezone(raw: &str, session_timezone: &str) -> Result<DataType> {
    let ast = lakeserve_parser::parse_data_type(raw)
        .map_err(|e| DataFusionError::Plan(format!("Failed to parse SQL type '{raw}': {e}")))?;
    let spec_dt = from_ast_data_type(ast)
        .map_err(|e| DataFusionError::Plan(format!("Failed to analyze SQL type '{raw}': {e}")))?;
    spec_to_arrow_data_type(&spec_dt, session_timezone, SchemaReader::Csv)
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion_common::internal_err;
    use lakeserve_common::spec::{
        ARROW_LIST_FIELD_NAME, ARROW_MAP_KEY_FIELD_NAME, ARROW_MAP_VALUE_FIELD_NAME,
    };

    use super::*;

    /// Valid rows, a null row, and an empty field parsed as null.
    #[test]
    fn test_from_csv_simple_struct() -> Result<()> {
        // "name,age" lines, including a null and an empty field
        let csv_data = vec![Some("alice,30"), Some("bob,25"), None, Some("charlie,")];
        let input_array = Arc::new(StringArray::from(csv_data)) as ArrayRef;
        let schema_str = Arc::new(StringArray::from(vec!["name STRING, age INT"])) as ArrayRef;
        let result = spark_from_csv_inner(&[input_array, schema_str], DEFAULT_SESSION_TIMEZONE)?;
        let struct_array = result.as_any().downcast_ref::<StructArray>();

        let Some(struct_array) = struct_array else {
            return internal_err!(
                "[test][{}] Expected StructArray",
                SparkFromCSV::FROM_CSV_NAME
            );
        };

        // There should be 4 entries total, and 1 null struct (the third)
        assert_eq!(struct_array.len(), 4);
        assert_eq!(struct_array.null_count(), 1);

        // Check the `name` field (Utf8)
        let name_array = struct_array.column_by_name("name");

        let Some(name_array) = name_array else {
            return internal_err!(
                "[test][{}] Expected `name` field not found",
                SparkFromCSV::FROM_CSV_NAME
            );
        };

        let name_array = name_array.as_any().downcast_ref::<StringArray>();

        let Some(name_array) = name_array else {
            return internal_err!(
                "[test][{}] Expected StringArray",
                SparkFromCSV::FROM_CSV_NAME
            );
        };

        assert_eq!(name_array.value(0), "alice");
        assert_eq!(name_array.value(1), "bob");
        assert!(name_array.is_null(2)); // Entire struct was null
        assert_eq!(name_array.value(3), "charlie");

        // Check the `age` field (Int32)
        let age_array = struct_array.column_by_name("age");

        let Some(age_array) = age_array else {
            return internal_err!(
                "[test][{}] Expected `age` field not found",
                SparkFromCSV::FROM_CSV_NAME
            );
        };

        let age_array = age_array.as_any().downcast_ref::<Int32Array>();

        let Some(age_array) = age_array else {
            return internal_err!(
                "[test][{}] Expected Int32Array",
                SparkFromCSV::FROM_CSV_NAME
            );
        };

        assert_eq!(age_array.value(0), 30);
        assert_eq!(age_array.value(1), 25);
        assert!(age_array.is_null(2)); // Struct was null
        assert!(age_array.is_null(3)); // Empty value parsed as null

        Ok(())
    }

    macro_rules! downcast_option {
        ($opt:expr_2021, $typ:ty, $err_msg:expr_2021) => {{
            let some_value = $opt;
            let some_value = match some_value {
                Some(value) => value,
                None => return internal_err!(concat!("[test][{}] ", $err_msg), SparkFromCSV::FROM_CSV_NAME),
            };
            let downcasted_value = some_value.as_any().downcast_ref::<$typ>();
            match downcasted_value {
                Some(downcasted_value) => downcasted_value,
                None => return internal_err!(concat!("[test][{}] ", stringify!(Expected $typ)), SparkFromCSV::FROM_CSV_NAME),
            }
        }};
    }

    #[test]
    fn test_from_csv_decimal_and_timestamp() -> Result<()> {
        let csv_data = vec![
            Some("9.99,2023-01-01 00:00:00"),
            Some("12.34,2024-05-06 15:45:00"),
            None,
            Some(",2025-01-01 12:00:00"),
            Some("7.77,"),
        ];
        let input_array = Arc::new(StringArray::from(csv_data)) as ArrayRef;
        let schema_str = Arc::new(StringArray::from(vec![
            "price DECIMAL(5,2), created TIMESTAMP",
        ])) as ArrayRef;
        let result = spark_from_csv_inner(&[input_array, schema_str], DEFAULT_SESSION_TIMEZONE)?;

        let struct_array: &StructArray = downcast_option!(
            result.as_any().downcast_ref::<StructArray>(),
            StructArray,
            "Expected StructArray"
        );

        assert_eq!(struct_array.len(), 5);
        assert_eq!(struct_array.null_count(), 1);

        let price_array: &Decimal128Array = downcast_option!(
            struct_array.column_by_name("price"),
            Decimal128Array,
            "Expected `price` field not found"
        );
        assert_eq!(price_array.value(0), 999);
        assert_eq!(price_array.value(1), 1234);
        assert!(price_array.is_null(2));
        assert!(price_array.is_null(3));
        assert_eq!(price_array.value(4), 777);

        let ts_array: &TimestampMicrosecondArray = downcast_option!(
            struct_array.column_by_name("created"),
            TimestampMicrosecondArray,
            "Expected `created` field not found"
        );
        assert_eq!(ts_array.value(0), 1672531200000000);
        assert_eq!(ts_array.value(1), 1715010300000000);
        assert!(ts_array.is_null(2));
        assert_eq!(ts_array.value(3), 1735732800000000);
        assert!(ts_array.is_null(4));

        Ok(())
    }

    #[test]
    fn test_from_csv_timestamp_uses_session_timezone() -> Result<()> {
        let csv_data = vec![Some("1970-01-01 00:00:00")];
        let input_array = Arc::new(StringArray::from(csv_data)) as ArrayRef;
        let schema_str = Arc::new(StringArray::from(vec!["created TIMESTAMP"])) as ArrayRef;
        let result = spark_from_csv_inner(&[input_array, schema_str], "Asia/Shanghai")?;

        let struct_array: &StructArray = downcast_option!(
            result.as_any().downcast_ref::<StructArray>(),
            StructArray,
            "Expected StructArray"
        );
        let ts_array: &TimestampMicrosecondArray = downcast_option!(
            struct_array.column_by_name("created"),
            TimestampMicrosecondArray,
            "Expected `created` field not found"
        );
        assert_eq!(ts_array.timezone(), Some("Asia/Shanghai"));
        assert_eq!(ts_array.value(0), -28_800_000_000);

        Ok(())
    }

    #[test]
    fn test_parse_data_type_array_struct_map() -> Result<()> {
        // ARRAY<INT> -> List(Int32)
        let dt = parse_data_type("ARRAY<INT>")?;
        let DataType::List(field) = &dt else {
            return internal_err!("expected List, got {:?}", dt);
        };
        assert_eq!(field.name(), ARROW_LIST_FIELD_NAME);
        assert_eq!(field.data_type(), &DataType::Int32);

        // STRUCT<a INT, b STRING> -> Struct with fields a, b
        let dt = parse_data_type("STRUCT<a INT, b STRING>")?;
        let DataType::Struct(fields) = &dt else {
            return internal_err!("expected Struct, got {:?}", dt);
        };
        assert_eq!(fields.len(), 2);
        assert_eq!(fields[0].name(), "a");
        assert_eq!(fields[0].data_type(), &DataType::Int32);
        assert_eq!(fields[1].name(), "b");
        assert_eq!(fields[1].data_type(), &DataType::Utf8);

        // MAP<STRING, INT> -> Map with key Utf8, value Int32
        let dt = parse_data_type("MAP<STRING, INT>")?;
        let DataType::Map(field, _) = &dt else {
            return internal_err!("expected Map, got {:?}", dt);
        };
        let DataType::Struct(entries) = field.data_type() else {
            return internal_err!("Map entries should be Struct");
        };
        let key_field = entries
            .iter()
            .find(|f| f.name() == ARROW_MAP_KEY_FIELD_NAME)
            .unwrap();
        let value_field = entries
            .iter()
            .find(|f| f.name() == ARROW_MAP_VALUE_FIELD_NAME)
            .unwrap();
        assert_eq!(key_field.data_type(), &DataType::Utf8);
        assert_eq!(value_field.data_type(), &DataType::Int32);

        Ok(())
    }

    #[test]
    fn test_parse_data_type_timestamp_respects_time_unit_and_timezone() -> Result<()> {
        let dt = parse_data_type("TIMESTAMP")?;
        assert_eq!(
            dt,
            DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC")))
        );

        let dt = parse_data_type_with_session_timezone("TIMESTAMP(3)", "Asia/Shanghai")?;
        assert_eq!(
            dt,
            DataType::Timestamp(TimeUnit::Millisecond, Some(Arc::from("Asia/Shanghai")))
        );

        let dt = parse_data_type_with_session_timezone("TIMESTAMP_NTZ(9)", "Asia/Shanghai")?;
        assert_eq!(dt, DataType::Timestamp(TimeUnit::Nanosecond, None));

        Ok(())
    }

    #[test]
    fn test_parse_fields_nested_struct() -> Result<()> {
        let fields = parse_fields(
            "id INT, addr STRUCT<city STRING, zip INT>",
            DEFAULT_SESSION_TIMEZONE,
        )?;
        assert_eq!(fields.len(), 2);
        assert_eq!(fields[0].name(), "id");
        assert_eq!(fields[0].data_type(), &DataType::Int32);

        let DataType::Struct(nested) = fields[1].data_type() else {
            return internal_err!("expected nested Struct, got {:?}", fields[1].data_type());
        };
        assert_eq!(nested.len(), 2);
        assert_eq!(nested[0].name(), "city");
        assert_eq!(nested[0].data_type(), &DataType::Utf8);
        assert_eq!(nested[1].name(), "zip");
        assert_eq!(nested[1].data_type(), &DataType::Int32);

        Ok(())
    }

    #[test]
    fn test_from_csv_schema_with_list_and_map() -> Result<()> {
        let csv_data = vec![Some("1,,")];
        let input_array = Arc::new(StringArray::from(csv_data)) as ArrayRef;
        let schema_str = Arc::new(StringArray::from(vec![
            "id INT, tags ARRAY<INT>, m MAP<STRING, INT>",
        ])) as ArrayRef;
        let result = spark_from_csv_inner(&[input_array, schema_str], DEFAULT_SESSION_TIMEZONE)?;

        let struct_array: &StructArray = downcast_option!(
            result.as_any().downcast_ref::<StructArray>(),
            StructArray,
            "Expected StructArray"
        );
        assert_eq!(struct_array.len(), 1);

        let id_col = struct_array.column_by_name("id").unwrap();
        assert_eq!(id_col.data_type(), &DataType::Int32);

        let tags_col = struct_array.column_by_name("tags").unwrap();
        assert!(matches!(tags_col.data_type(), DataType::List(_)));
        assert!(tags_col.is_null(0));

        let m_col = struct_array.column_by_name("m").unwrap();
        assert!(matches!(m_col.data_type(), DataType::Map(_, _)));
        assert!(m_col.is_null(0));

        Ok(())
    }

    #[test]
    fn test_from_csv_schema_nested_struct() -> Result<()> {
        let csv_data = vec![Some("42,")];
        let input_array = Arc::new(StringArray::from(csv_data)) as ArrayRef;
        let schema_str = Arc::new(StringArray::from(vec![
            "id INT, addr STRUCT<city STRING, zip INT>",
        ])) as ArrayRef;
        let result = spark_from_csv_inner(&[input_array, schema_str], DEFAULT_SESSION_TIMEZONE)?;

        let struct_array: &StructArray = downcast_option!(
            result.as_any().downcast_ref::<StructArray>(),
            StructArray,
            "Expected StructArray"
        );
        assert_eq!(struct_array.len(), 1);

        let id_col = struct_array.column_by_name("id").unwrap();
        assert_eq!(id_col.data_type(), &DataType::Int32);
        let id_arr = id_col.as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!(id_arr.value(0), 42);

        let addr_col = struct_array.column_by_name("addr").unwrap();
        assert!(matches!(addr_col.data_type(), DataType::Struct(_)));
        assert!(addr_col.is_null(0));

        Ok(())
    }
}
