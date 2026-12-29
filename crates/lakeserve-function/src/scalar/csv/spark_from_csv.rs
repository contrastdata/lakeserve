use std::collections::HashSet;
use std::sync::Arc;

use datafusion::arrow::array::timezone::Tz;
use datafusion::arrow::array::*;
use datafusion::arrow::datatypes::*;
use datafusion::error::{DataFusionError, Result};
use datafusion_common::{ScalarValue, exec_err, plan_err};
use datafusion_expr::function::Hint;
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature,
};
use datafusion_expr_common::signature::Volatility;
use lakeserve_common::spec;
use lakeserve_common_datafusion::utils::datetime::localize_with_fallback;
use lakeserve_sql_analyzer::data_type::from_ast_data_type;
use lakeserve_sql_analyzer::parser as lakeserve_parser;

use crate::functions_nested_utils::*;
use crate::functions_utils::make_scalar_function;
use crate::scalar::csv::options::{
    CsvFunction, find_option, find_option_with_alias, reject_null_entries, validate_options,
};
use crate::scalar::datetime::format::DateTimeFormat;
use crate::scalar::text_format::{
    SchemaReader, default_parsing_format, parsing_format_option, schema_literal,
    spec_to_arrow_data_type,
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

/// The options of `from_csv`: the field separator, timestamp and date formats, and timezone.
#[derive(Debug)]
struct SparkFromCSVOptions {
    sep: String,
    timestamp_format: DateTimeFormat,
    date_format: DateTimeFormat,
    timezone: Option<String>,
}

impl SparkFromCSVOptions {
    pub const SEP_OPTION: &'static str = "sep";
    pub const DELIMITER_OPTION: &'static str = "delimiter";
    pub const SEP_DEFAULT: &'static str = ",";
    pub const TIMESTAMP_FORMAT_OPTION: &'static str = "timestampFormat";
    pub const DATE_FORMAT_OPTION: &'static str = "dateFormat";
    pub const TIMEZONE_OPTION: &'static str = "timeZone";

    pub const TIMESTAMP_FORMAT_DEFAULT: &'static str = "yyyy-MM-dd HH:mm:ss";
    pub const DATE_FORMAT_DEFAULT: &'static str = "yyyy-MM-dd";

    /// Build `SparkFromCSVOptions` from a DataFusion `MapArray` of key-value pairs.
    fn from_map(map: &MapArray) -> Result<Self> {
        validate_options(map, CsvFunction::From)?;

        // Read through the case-insensitive, sep-before-delimiter path; `sep` wins over `delimiter`.
        let sep = find_option_with_alias(map, Self::SEP_OPTION, Self::DELIMITER_OPTION)
            .unwrap_or(Self::SEP_DEFAULT)
            .to_string();

        let timestamp_format = parsing_format_option(
            find_option(map, Self::TIMESTAMP_FORMAT_OPTION),
            Self::TIMESTAMP_FORMAT_DEFAULT,
        )?;
        let date_format = parsing_format_option(
            find_option(map, Self::DATE_FORMAT_OPTION),
            Self::DATE_FORMAT_DEFAULT,
        )?;

        let timezone = find_option(map, Self::TIMEZONE_OPTION).map(str::to_string);

        Ok(Self {
            sep,
            timestamp_format,
            date_format,
            timezone,
        })
    }
}

impl Default for SparkFromCSVOptions {
    /// Returns the default parsing options (comma separator, ISO timestamp/date formats, no timezone).
    fn default() -> Self {
        Self {
            sep: Self::SEP_DEFAULT.to_string(),
            timestamp_format: default_parsing_format(Self::TIMESTAMP_FORMAT_DEFAULT),
            date_format: default_parsing_format(Self::DATE_FORMAT_DEFAULT),
            timezone: None,
        }
    }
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

/// Parses CSV lines into a `StructArray` of the schema.
///
/// # Parameters
/// - `args[0]` is a `StringArray` of the CSV lines.
/// - `args[1]` is a `StringArray` of the schema definition.
/// - `args[2]` (optional) is a `MapArray` of options such as the separator and timestamp format.
///
/// # Errors
/// - The number of arguments is not 2 or 3.
/// - The schema string does not parse.
/// - A line has the wrong number of fields, or a value does not convert to its type.
fn spark_from_csv_inner(args: &[ArrayRef], session_timezone: &str) -> Result<ArrayRef> {
    if args.len() < 2 || args.len() > 3 {
        return exec_err!(
            "`{}` function requires 2 or 3 arguments, got {}",
            SparkFromCSV::FROM_CSV_NAME,
            args.len()
        );
    };

    let array: &StringArray = downcast_arg!(&args[0], StringArray);
    let schema_str: &StringArray = downcast_arg!(&args[1], StringArray);
    let schema_str: &str = if schema_str.is_empty() {
        return exec_err!(
            "`{}` function requires a schema string, got an empty string",
            SparkFromCSV::FROM_CSV_NAME
        );
    } else {
        schema_str.value(0)
    };

    // Spark validates option values lazily, inside the non-null evaluation path, so a bad option
    // is not seen when every input row is NULL. A structurally invalid map (a NULL key or value)
    // is still rejected eagerly, because Spark fails that during map conversion.
    let options: SparkFromCSVOptions = if let Some(options) = args.get(2) {
        let map = downcast_arg!(options, MapArray);
        reject_null_entries(map, CsvFunction::From)?;
        if array.null_count() < array.len() {
            SparkFromCSVOptions::from_map(map)?
        } else {
            SparkFromCSVOptions::default()
        }
    } else {
        SparkFromCSVOptions::default()
    };

    let fields: Fields = parse_fields(schema_str, session_timezone)?;

    let mut children_scalars: Vec<Vec<ScalarValue>> =
        vec![Vec::with_capacity(array.len()); fields.len()];
    let mut validity: Vec<bool> = Vec::with_capacity(array.len());

    for i in 0..array.len() {
        if array.is_null(i) {
            for j in 0..children_scalars.len() {
                children_scalars[j].push(ScalarValue::try_new_null(fields[j].data_type())?);
            }
            validity.push(false);
        } else {
            let line: &str = array.value(i);
            let values: Vec<ScalarValue> =
                parse_csv_line_to_scalar_values(line, &options, &fields)?;
            for (j, value) in values.into_iter().enumerate() {
                children_scalars[j].push(value);
            }
            validity.push(true);
        }
    }

    let children_arrays: Vec<ArrayRef> = children_scalars
        .into_iter()
        .map(|arr| ScalarValue::iter_to_array(arr))
        .collect::<Result<_>>()?;

    Ok(Arc::new(StructArray::new(
        fields,
        children_arrays,
        Some(validity.into()),
    )))
}

/// Splits a CSV line on the separator and converts each value to the type of its field.
///
/// # Errors
/// - The number of values in the line does not match the number of fields.
/// - A value cannot be converted to the type of its field.
fn parse_csv_line_to_scalar_values(
    line: &str,
    options: &SparkFromCSVOptions,
    fields: &Fields,
) -> Result<Vec<ScalarValue>> {
    let values: Vec<&str> = line.split(&options.sep).map(|s| s.trim()).collect();

    if values.len() != fields.len() {
        return exec_err!(
            "CSV line has {} values but schema expects {} fields: '{}'",
            values.len(),
            fields.len(),
            line
        );
    }

    values
        .iter()
        .zip(fields.iter())
        .map(|(value, field)| {
            if value.is_empty() {
                ScalarValue::try_new_null(field.data_type())
            } else {
                match field.data_type() {
                    DataType::Timestamp(_, _) => parse_timestamp(field.data_type(), value, options),
                    DataType::Date32 | DataType::Date64 => {
                        parse_date(field.data_type(), value, options)
                    }
                    _ => ScalarValue::try_from_string(value.to_string(), field.data_type()),
                }
            }
        })
        .collect()
}

/// Parses a timestamp of `data_type` from `value` with the Java-compatible format of `options`.
///
/// # Errors
/// Returns an error if `value` does not match the format.
fn parse_timestamp(
    data_type: &DataType,
    value: &str,
    options: &SparkFromCSVOptions,
) -> Result<ScalarValue> {
    let (time_unit, timezone) = match data_type {
        DataType::Timestamp(time_unit, timezone) => (*time_unit, timezone.clone()),
        _ => {
            return exec_err!(
                "Expected timestamp data type for CSV timestamp parsing, got {data_type:?}"
            );
        }
    };

    let parsed = options
        .timestamp_format
        .parse_datetime_value(value)
        .map_err(|e| {
            DataFusionError::Execution(format!("Failed to parse timestamp '{value}': {e}"))
        })?;
    let naive_datetime = parsed.datetime;
    // Preserve option validation even when NTZ ignores the timezone's value.
    let option_timezone = match (parsed.offset, options.timezone.as_deref()) {
        (None, Some(tz)) => Some(
            tz.parse::<Tz>()
                .map_err(|e| DataFusionError::Execution(format!("Invalid timezone '{tz}': {e}")))?,
        ),
        _ => None,
    };

    let utc_datetime = if timezone.is_none() {
        // TIMESTAMP_NTZ ignores both the session timezone and the timeZone option.
        naive_datetime.and_utc()
    } else if let Some(offset) = parsed.offset {
        // Use explicit offset from the parsed value
        parsed
            .datetime
            .and_local_timezone(offset)
            .single()
            .map(|x| x.to_utc())
            .ok_or_else(|| DataFusionError::Execution("cannot apply parsed offset".to_string()))?
    } else if let Some(tz) = option_timezone {
        // Use user-provided timezone from options
        localize_with_fallback(&tz, &naive_datetime)?
    } else if let Some(tz) = timezone.as_ref() {
        // Use timezone from the schema (session timezone)
        let tz: Tz = tz
            .as_ref()
            .parse()
            .map_err(|e| DataFusionError::Execution(format!("Invalid timezone '{tz}': {e}")))?;
        localize_with_fallback(&tz, &naive_datetime)?
    } else {
        // No timezone, treat as UTC
        naive_datetime.and_utc()
    };

    match time_unit {
        TimeUnit::Second => Ok(ScalarValue::TimestampSecond(
            Some(utc_datetime.timestamp()),
            timezone,
        )),
        TimeUnit::Millisecond => Ok(ScalarValue::TimestampMillisecond(
            Some(utc_datetime.timestamp_millis()),
            timezone,
        )),
        TimeUnit::Microsecond => Ok(ScalarValue::TimestampMicrosecond(
            Some(utc_datetime.timestamp_micros()),
            timezone,
        )),
        TimeUnit::Nanosecond => {
            let nanos = utc_datetime.timestamp_nanos_opt().ok_or_else(|| {
                DataFusionError::Execution(format!(
                    "Failed to parse timestamp '{value}': value out of range for nanoseconds"
                ))
            })?;
            Ok(ScalarValue::TimestampNanosecond(Some(nanos), timezone))
        }
    }
}

/// Parses a date of `data_type` (Date32 or Date64) from `value` with the Java-compatible format
/// of `options`.
///
/// # Errors
/// Returns an error if `value` does not match the format.
fn parse_date(
    data_type: &DataType,
    value: &str,
    options: &SparkFromCSVOptions,
) -> Result<ScalarValue> {
    let parsed = options
        .date_format
        .parse_datetime_value(value)
        .map_err(|e| DataFusionError::Execution(format!("Failed to parse date '{value}': {e}")))?;
    let naive_date = parsed.datetime.date();

    match data_type {
        DataType::Date32 => {
            let days = naive_date
                .signed_duration_since(
                    #[expect(clippy::unwrap_used)]
                    chrono::NaiveDate::from_ymd_opt(1970, 1, 1).unwrap(),
                )
                .num_days() as i32;
            Ok(ScalarValue::Date32(Some(days)))
        }
        DataType::Date64 => {
            let millis = naive_date
                .signed_duration_since(
                    #[expect(clippy::unwrap_used)]
                    chrono::NaiveDate::from_ymd_opt(1970, 1, 1).unwrap(),
                )
                .num_milliseconds();
            Ok(ScalarValue::Date64(Some(millis)))
        }
        _ => exec_err!("Expected date data type for CSV date parsing, got {data_type:?}"),
    }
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
        out.push(Arc::new(Field::new(name, dt, f.nullable)));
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
