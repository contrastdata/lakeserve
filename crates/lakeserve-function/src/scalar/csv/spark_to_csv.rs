use std::sync::Arc;

use chrono::prelude::*;
use datafusion::arrow::array::timezone::Tz;
use datafusion::arrow::array::*;
use datafusion::arrow::datatypes::*;
use datafusion::error::{DataFusionError, Result};
use datafusion_common::{ScalarValue, exec_err, internal_err, plan_err};
use datafusion_expr::{
    ColumnarValue, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature,
};
use datafusion_expr_common::signature::Volatility;
use lazy_static::lazy_static;

use crate::functions_utils::make_scalar_function;
use crate::scalar::csv::options::{
    CsvFunction, find_option, find_option_with_alias, parse_bool_option, reject_null_entries,
    validate_options,
};
use crate::scalar::datetime::format::{
    DateTimeFormat, DateTimeFormatInput, TimePrecision, TimeZoneDisplay, TimestampKind,
};

fn default_timestamp_format() -> DateTimeFormat {
    #[expect(clippy::expect_used)]
    DateTimeFormat::for_formatting(SparkToCsvOptions::TIMESTAMP_FORMAT_DEFAULT)
        .expect("default timestamp format should be valid")
}

fn default_date_format() -> DateTimeFormat {
    #[expect(clippy::expect_used)]
    DateTimeFormat::for_formatting(SparkToCsvOptions::DATE_FORMAT_DEFAULT)
        .expect("default date format should be valid")
}

fn default_ltz_format() -> DateTimeFormat {
    #[expect(clippy::expect_used)]
    DateTimeFormat::for_formatting("yyyy-MM-dd'T'HH:mm:ss.SSSXXX")
        .expect("default timestamp LTZ format should be valid")
}

lazy_static! {
    static ref DEFAULT_TIMESTAMP_FORMAT: DateTimeFormat = default_timestamp_format();
    static ref DEFAULT_DATE_FORMAT: DateTimeFormat = default_date_format();
    static ref DEFAULT_LTZ_FORMAT: DateTimeFormat = default_ltz_format();
}

#[cfg(test)]
const DEFAULT_SESSION_TIMEZONE: &str = "UTC";

/// Spark's `to_csv` (`StructsToCsv`): serializes a column of struct values into CSV strings.
///
/// Parameters:
/// - `args[0]`: a `StructArray`, each row one struct to serialize.
/// - `args[1]` (optional): a `MapArray` of CSV options (e.g. `sep`, `timestampFormat`,
///   `dateFormat`).
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkToCsv {
    session_timezone: Arc<str>,
    signature: Signature,
}

/// Configuration options for the `to_csv` function.
#[derive(Debug)]
struct SparkToCsvOptions {
    sep: String,
    quote: char,
    escape: char,
    escape_quotes: bool,
    quote_all: bool,
    null_value: String,
    null_value_set: bool,
    empty_value: String,
    ignore_leading_whitespace: bool,
    ignore_trailing_whitespace: bool,
    timestamp_format: DateTimeFormat,
    date_format: DateTimeFormat,
}

impl SparkToCsvOptions {
    pub const SEP_OPTION: &'static str = "sep";
    pub const DELIMITER_OPTION: &'static str = "delimiter";
    pub const SEP_DEFAULT: &'static str = ",";
    pub const QUOTE_OPTION: &'static str = "quote";
    pub const QUOTE_DEFAULT: char = '"';
    pub const ESCAPE_OPTION: &'static str = "escape";
    pub const ESCAPE_DEFAULT: char = '\\';
    pub const ESCAPE_QUOTES_OPTION: &'static str = "escapeQuotes";
    pub const QUOTE_ALL_OPTION: &'static str = "quoteAll";
    pub const NULL_VALUE_OPTION: &'static str = "nullValue";
    pub const EMPTY_VALUE_OPTION: &'static str = "emptyValue";
    pub const EMPTY_VALUE_DEFAULT: &'static str = "\"\"";
    pub const IGNORE_LEADING_WHITESPACE_OPTION: &'static str = "ignoreLeadingWhiteSpace";
    pub const IGNORE_TRAILING_WHITESPACE_OPTION: &'static str = "ignoreTrailingWhiteSpace";
    pub const TIMESTAMP_FORMAT_OPTION: &'static str = "timestampFormat";
    pub const DATE_FORMAT_OPTION: &'static str = "dateFormat";

    // Default formats matching Spark's defaults
    pub const TIMESTAMP_FORMAT_DEFAULT: &'static str = "yyyy-MM-dd'T'HH:mm:ss.SSS";
    pub const DATE_FORMAT_DEFAULT: &'static str = "yyyy-MM-dd";

    /// Build `SparkToCsvOptions` from a DataFusion `MapArray` of key-value pairs.
    fn from_map(map: &MapArray) -> Result<Self> {
        validate_options(map, CsvFunction::To)?;

        let sep = find_option_with_alias(map, Self::SEP_OPTION, Self::DELIMITER_OPTION)
            .unwrap_or(Self::SEP_DEFAULT)
            .to_string();

        let quote = parse_char_option(find_option(map, Self::QUOTE_OPTION), Self::QUOTE_DEFAULT);
        let escape = parse_char_option(find_option(map, Self::ESCAPE_OPTION), Self::ESCAPE_DEFAULT);
        let escape_quotes = parse_bool_option(
            find_option(map, Self::ESCAPE_QUOTES_OPTION),
            Self::ESCAPE_QUOTES_OPTION,
            true,
        )?;
        let quote_all = parse_bool_option(
            find_option(map, Self::QUOTE_ALL_OPTION),
            Self::QUOTE_ALL_OPTION,
            false,
        )?;
        let null_value = find_option(map, Self::NULL_VALUE_OPTION);
        let null_value_set = null_value.is_some();
        let null_value = null_value.unwrap_or_default().to_string();
        let empty_value = find_option(map, Self::EMPTY_VALUE_OPTION)
            .unwrap_or(Self::EMPTY_VALUE_DEFAULT)
            .to_string();
        let ignore_leading_whitespace = parse_bool_option(
            find_option(map, Self::IGNORE_LEADING_WHITESPACE_OPTION),
            Self::IGNORE_LEADING_WHITESPACE_OPTION,
            true,
        )?;
        let ignore_trailing_whitespace = parse_bool_option(
            find_option(map, Self::IGNORE_TRAILING_WHITESPACE_OPTION),
            Self::IGNORE_TRAILING_WHITESPACE_OPTION,
            true,
        )?;

        let timestamp_format = find_option(map, Self::TIMESTAMP_FORMAT_OPTION)
            .map(DateTimeFormat::for_formatting)
            .transpose()?
            .unwrap_or_else(|| DEFAULT_TIMESTAMP_FORMAT.clone());

        let date_format = find_option(map, Self::DATE_FORMAT_OPTION)
            .map(DateTimeFormat::for_formatting)
            .transpose()?
            .unwrap_or_else(|| DEFAULT_DATE_FORMAT.clone());

        Ok(Self {
            sep,
            quote,
            escape,
            escape_quotes,
            quote_all,
            null_value,
            null_value_set,
            empty_value,
            ignore_leading_whitespace,
            ignore_trailing_whitespace,
            timestamp_format,
            date_format,
        })
    }
}

impl Default for SparkToCsvOptions {
    fn default() -> Self {
        Self {
            sep: Self::SEP_DEFAULT.to_string(),
            quote: Self::QUOTE_DEFAULT,
            escape: Self::ESCAPE_DEFAULT,
            escape_quotes: true,
            quote_all: false,
            null_value: String::new(),
            null_value_set: false,
            empty_value: Self::EMPTY_VALUE_DEFAULT.to_string(),
            ignore_leading_whitespace: true,
            ignore_trailing_whitespace: true,
            timestamp_format: DEFAULT_TIMESTAMP_FORMAT.clone(),
            date_format: DEFAULT_DATE_FORMAT.clone(),
        }
    }
}

impl SparkToCsv {
    pub const TO_CSV_NAME: &'static str = "to_csv";

    /// `session_timezone` is the Spark session timezone (e.g. `"UTC"`, `"Asia/Shanghai"`).
    /// It is used to localize `TIMESTAMP` (LTZ) values when formatting to CSV,
    /// and for codec serialization in distributed mode.
    pub fn new(session_timezone: Arc<str>) -> Self {
        Self {
            session_timezone,
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }

    pub fn session_timezone(&self) -> &str {
        &self.session_timezone
    }

    fn column_name(args: &[Expr]) -> String {
        let Some(input) = args.first() else {
            return format!("{}()", Self::TO_CSV_NAME);
        };
        format!("{}({})", Self::TO_CSV_NAME, input.schema_name())
    }
}

impl ScalarUDFImpl for SparkToCsv {
    fn name(&self) -> &str {
        Self::TO_CSV_NAME
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    /// Spark: `StructsToCsv.nullable = true`, unconditional.
    /// <https://github.com/apache/spark/blob/v4.2.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/csvExpressions.scala#L227>
    fn return_field_from_args(&self, _args: ReturnFieldArgs) -> Result<FieldRef> {
        Ok(Arc::new(Field::new(self.name(), DataType::Utf8, true)))
    }

    fn schema_name(&self, args: &[Expr]) -> Result<String> {
        Ok(Self::column_name(args))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let session_timezone = self.session_timezone.to_string();
        let ScalarFunctionArgs { args, .. } = args;
        make_scalar_function(
            move |inner_args| spark_to_csv_inner(inner_args, session_timezone.as_str()),
            vec![],
        )(&args)
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        match arg_types {
            [DataType::Struct(_)] => Ok(vec![arg_types[0].clone()]),
            [DataType::Struct(_), DataType::Map(_, _)] => {
                Ok(vec![arg_types[0].clone(), arg_types[1].clone()])
            }
            _ => plan_err!(
                "`{}` function requires 1 or 2 arguments: a struct and an optional options map, got {:?}",
                Self::TO_CSV_NAME,
                arg_types
            ),
        }
    }
}

/// Serializes each row of the input `StructArray`, its fields joined with the configured
/// separator.
///
/// # Parameters
/// - `args[0]`: `StructArray`, the rows to serialize.
/// - `args[1]` (optional): `MapArray` of CSV options (sep, timestampFormat, dateFormat).
/// - `session_timezone`: the Spark session timezone, used to localize
///   `TIMESTAMP` (LTZ) values when formatting to CSV.
///
/// # Returns
/// A `StringArray` where each entry is the CSV representation of the struct row,
/// or `null` if the input row was null.
fn spark_to_csv_inner(args: &[ArrayRef], session_timezone: &str) -> Result<ArrayRef> {
    if args.is_empty() || args.len() > 2 {
        return exec_err!(
            "`{}` function requires 1 or 2 arguments, got {}",
            SparkToCsv::TO_CSV_NAME,
            args.len()
        );
    }

    let struct_array = args[0]
        .as_any()
        .downcast_ref::<StructArray>()
        .ok_or_else(|| {
            DataFusionError::Execution(format!(
                "`{}` function requires a StructArray as first argument",
                SparkToCsv::TO_CSV_NAME
            ))
        })?;

    let num_rows = struct_array.len();

    // Option values are validated lazily (inside `from_map`), so a bad option is not seen when
    // every input struct is NULL; a structurally invalid map (NULL key/value) is rejected eagerly.
    let options: SparkToCsvOptions = if let Some(opts) = args.get(1) {
        let map = opts.as_any().downcast_ref::<MapArray>().ok_or_else(|| {
            DataFusionError::Execution(format!(
                "`{}` function requires a MapArray as second argument",
                SparkToCsv::TO_CSV_NAME
            ))
        })?;
        reject_null_entries(map, CsvFunction::To)?;
        if struct_array.null_count() < num_rows {
            SparkToCsvOptions::from_map(map)?
        } else {
            SparkToCsvOptions::default()
        }
    } else {
        SparkToCsvOptions::default()
    };

    let fields = struct_array.fields();
    let columns = struct_array.columns();

    // Each field (and the separator) is written straight into the reused `row`, then appended
    // once into the Arrow buffer. Only the item count is reserved: the CSV row length is
    // unknown up front, and the value buffer grows on its own.
    let mut builder = StringBuilder::with_capacity(num_rows, 0);
    let mut row = String::new();

    for row_idx in 0..num_rows {
        if struct_array.is_null(row_idx) {
            builder.append_null();
            continue;
        }

        row.clear();
        for (col_idx, field) in fields.iter().enumerate() {
            if col_idx > 0 {
                row.push_str(&options.sep);
            }
            let col = &columns[col_idx];
            if col.is_null(row_idx) {
                row.push_str(&write_csv_null_field(&options));
            } else {
                let value_str = format_field_to_csv(
                    col,
                    row_idx,
                    field.data_type(),
                    &options,
                    session_timezone,
                )?;
                row.push_str(&write_csv_field(&value_str, &options));
            }
        }

        builder.append_value(&row);
    }

    Ok(Arc::new(builder.finish()))
}

/// Extracts a timestamp value from an Arrow array at `row_idx` as microseconds,
/// then formats it as a UTC string using the configured `timestampFormat` option.
///
/// For TIMESTAMP (LTZ), the output is localized to the session timezone with an
/// ISO 8601 offset (e.g. `+08:00` or `Z` for UTC), matching Spark's behaviour.
/// For TIMESTAMP_NTZ, no timezone offset is appended.
fn format_timestamp_field(
    array: &ArrayRef,
    row_idx: usize,
    time_unit: &TimeUnit,
    tz_opt: &Option<Arc<str>>,
    options: &SparkToCsvOptions,
    session_timezone: &str,
) -> Result<String> {
    // Normalise every variant to microseconds for uniform handling.
    let micros = match time_unit {
        TimeUnit::Second => {
            let arr = array
                .as_any()
                .downcast_ref::<TimestampSecondArray>()
                .ok_or_else(|| {
                    DataFusionError::Execution("Expected TimestampSecondArray".to_string())
                })?;
            arr.value(row_idx) * 1_000_000
        }
        TimeUnit::Millisecond => {
            let arr = array
                .as_any()
                .downcast_ref::<TimestampMillisecondArray>()
                .ok_or_else(|| {
                    DataFusionError::Execution("Expected TimestampMillisecondArray".to_string())
                })?;
            arr.value(row_idx) * 1_000
        }
        TimeUnit::Microsecond => {
            let arr = array
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .ok_or_else(|| {
                    DataFusionError::Execution("Expected TimestampMicrosecondArray".to_string())
                })?;
            arr.value(row_idx)
        }
        TimeUnit::Nanosecond => {
            let arr = array
                .as_any()
                .downcast_ref::<TimestampNanosecondArray>()
                .ok_or_else(|| {
                    DataFusionError::Execution("Expected TimestampNanosecondArray".to_string())
                })?;
            arr.value(row_idx) / 1_000
        }
    };

    let secs = micros.div_euclid(1_000_000);
    let nanos = (micros.rem_euclid(1_000_000) * 1_000) as u32;

    if tz_opt.is_some() {
        // TIMESTAMP LTZ: localize to session timezone and emit offset
        let tz: Tz = session_timezone.parse().map_err(|e| {
            DataFusionError::Execution(format!(
                "Invalid session timezone '{session_timezone}': {e}"
            ))
        })?;
        let utc_dt = DateTime::<Utc>::from_timestamp(secs, nanos).ok_or_else(|| {
            DataFusionError::Execution(format!("Timestamp out of range: {micros}"))
        })?;
        let local_dt = utc_dt.with_timezone(&tz);
        let input = DateTimeFormatInput {
            datetime: local_dt.naive_local(),
            timezone: Some(TimeZoneDisplay {
                offset: local_dt.offset().fix(),
                name: Some(session_timezone),
            }),
            zone_id: Some(session_timezone),
            timestamp_kind: TimestampKind::Normal,
            precision: TimePrecision::Microsecond,
        };
        if options.timestamp_format == *DEFAULT_TIMESTAMP_FORMAT {
            DEFAULT_LTZ_FORMAT.format(input)
        } else {
            options.timestamp_format.format(input)
        }
    } else {
        // TIMESTAMP_NTZ: no timezone, no offset suffix
        let naive = DateTime::from_timestamp(secs, nanos)
            .map(|dt| dt.naive_utc())
            .ok_or_else(|| {
                DataFusionError::Execution(format!("Timestamp out of range: {micros}"))
            })?;
        options.timestamp_format.format(DateTimeFormatInput {
            datetime: naive,
            timezone: None,
            zone_id: None,
            timestamp_kind: TimestampKind::Normal,
            precision: TimePrecision::Microsecond,
        })
    }
}

/// Converts a single struct field cell from an Arrow array into its CSV string representation.
///
/// - `Timestamp` → formatted via [`format_timestamp_field`] using `timestampFormat` option.
/// - Null cells are handled upstream in `spark_to_csv_inner`.
/// - `Date32` / `Date64` → formatted using `dateFormat` option.
/// - Everything else → plain value string via `ScalarValue`.
fn format_field_to_csv(
    array: &ArrayRef,
    row_idx: usize,
    data_type: &DataType,
    options: &SparkToCsvOptions,
    session_timezone: &str,
) -> Result<String> {
    match data_type {
        DataType::Timestamp(time_unit, tz_opt) => {
            format_timestamp_field(array, row_idx, time_unit, tz_opt, options, session_timezone)
        }

        // Dates: format with user-specified or default dateFormat
        DataType::Date32 => {
            let arr = array
                .as_any()
                .downcast_ref::<Date32Array>()
                .ok_or_else(|| DataFusionError::Execution("Expected Date32Array".to_string()))?;
            let days = arr.value(row_idx);
            // Arrow Date32 = signed days since Unix epoch (1970-01-01)
            // Negative values represent pre-epoch dates (e.g. -1 = 1969-12-31)
            let date = NaiveDate::from_ymd_opt(1970, 1, 1)
                .and_then(|epoch| epoch.checked_add_signed(chrono::Duration::days(days as i64)))
                .ok_or_else(|| {
                    DataFusionError::Execution(format!("Date32 value out of range: {days}"))
                })?;
            options.date_format.format(DateTimeFormatInput {
                datetime: date.and_hms_opt(0, 0, 0).ok_or_else(|| {
                    DataFusionError::Execution(format!("Date32 value out of range: {days}"))
                })?,
                timezone: None,
                zone_id: None,
                timestamp_kind: TimestampKind::Normal,
                precision: TimePrecision::Second,
            })
        }

        DataType::Date64 => {
            let arr = array
                .as_any()
                .downcast_ref::<Date64Array>()
                .ok_or_else(|| DataFusionError::Execution("Expected Date64Array".to_string()))?;
            let millis = arr.value(row_idx);
            let secs = millis.div_euclid(1_000);
            let date = DateTime::<Utc>::from_timestamp(secs, 0)
                .map(|dt| dt.date_naive())
                .ok_or_else(|| {
                    DataFusionError::Execution(format!("Date64 value out of range: {millis}"))
                })?;
            options.date_format.format(DateTimeFormatInput {
                datetime: date.and_hms_opt(0, 0, 0).ok_or_else(|| {
                    DataFusionError::Execution(format!("Date64 value out of range: {millis}"))
                })?,
                timezone: None,
                zone_id: None,
                timestamp_kind: TimestampKind::Normal,
                precision: TimePrecision::Second,
            })
        }

        DataType::List(field) => {
            let arr = array
                .as_any()
                .downcast_ref::<ListArray>()
                .ok_or_else(|| DataFusionError::Execution("Expected ListArray".to_string()))?;
            format_list_to_csv(
                &arr.value(row_idx),
                field.data_type(),
                options,
                session_timezone,
            )
        }

        DataType::LargeList(field) => {
            let arr = array
                .as_any()
                .downcast_ref::<LargeListArray>()
                .ok_or_else(|| DataFusionError::Execution("Expected LargeListArray".to_string()))?;
            format_list_to_csv(
                &arr.value(row_idx),
                field.data_type(),
                options,
                session_timezone,
            )
        }

        DataType::FixedSizeList(field, _) => {
            let arr = array
                .as_any()
                .downcast_ref::<FixedSizeListArray>()
                .ok_or_else(|| {
                    DataFusionError::Execution("Expected FixedSizeListArray".to_string())
                })?;
            format_list_to_csv(
                &arr.value(row_idx),
                field.data_type(),
                options,
                session_timezone,
            )
        }

        DataType::Map(_, _) => {
            let arr = array
                .as_any()
                .downcast_ref::<MapArray>()
                .ok_or_else(|| DataFusionError::Execution("Expected MapArray".to_string()))?;
            format_map_to_csv(arr, row_idx, options, session_timezone)
        }

        DataType::Struct(_) => {
            let arr = array
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(|| DataFusionError::Execution("Expected StructArray".to_string()))?;
            format_struct_to_csv(arr, row_idx, options, session_timezone)
        }

        // All other types: use ScalarValue display
        _ => {
            let scalar = ScalarValue::try_from_array(array, row_idx)?;
            // Use ScalarValue::to_string alternatives that return the raw value
            // without type annotations (e.g. "42" not "Int32(42)")
            Ok(scalar_to_display_string(&scalar))
        }
    }
}

fn format_list_to_csv(
    values: &ArrayRef,
    element_type: &DataType,
    options: &SparkToCsvOptions,
    session_timezone: &str,
) -> Result<String> {
    let mut output = String::from("[");
    for i in 0..values.len() {
        if i > 0 {
            output.push(',');
        }
        if values.is_null(i) {
            append_nested_null(&mut output, options);
        } else {
            if i > 0 {
                output.push(' ');
            }
            output.push_str(&format_field_to_csv(
                values,
                i,
                element_type,
                options,
                session_timezone,
            )?);
        }
    }
    output.push(']');
    Ok(output)
}

fn format_map_to_csv(
    map_array: &MapArray,
    index: usize,
    options: &SparkToCsvOptions,
    session_timezone: &str,
) -> Result<String> {
    let entries = map_array.value(index);
    let struct_array = entries
        .as_any()
        .downcast_ref::<StructArray>()
        .ok_or_else(|| {
            DataFusionError::Execution("Map entries should be StructArray".to_string())
        })?;
    let fields = struct_array.fields();
    let keys = struct_array.column(0);
    let values = struct_array.column(1);
    let key_type = fields[0].data_type();
    let value_type = fields[1].data_type();

    let mut output = String::from("{");
    for i in 0..keys.len() {
        if i > 0 {
            output.push_str(", ");
        }
        output.push_str(&format_field_to_csv(
            keys,
            i,
            key_type,
            options,
            session_timezone,
        )?);
        output.push_str(" ->");
        if values.is_null(i) {
            append_nested_null(&mut output, options);
        } else {
            output.push(' ');
            output.push_str(&format_field_to_csv(
                values,
                i,
                value_type,
                options,
                session_timezone,
            )?);
        }
    }
    output.push('}');
    Ok(output)
}

fn format_struct_to_csv(
    struct_array: &StructArray,
    index: usize,
    options: &SparkToCsvOptions,
    session_timezone: &str,
) -> Result<String> {
    let fields = struct_array.fields();
    let columns = struct_array.columns();
    let mut output = String::from("{");

    for (i, (field, column)) in fields.iter().zip(columns.iter()).enumerate() {
        if i > 0 {
            output.push(',');
        }
        if column.is_null(index) {
            append_nested_null(&mut output, options);
        } else {
            if i > 0 {
                output.push(' ');
            }
            output.push_str(&format_field_to_csv(
                column,
                index,
                field.data_type(),
                options,
                session_timezone,
            )?);
        }
    }
    output.push('}');
    Ok(output)
}

fn append_nested_null(output: &mut String, options: &SparkToCsvOptions) {
    if options.null_value_set {
        // Spark prefixes nested nullValue with a space, including first list/struct elements.
        output.push(' ');
        output.push_str(&options.null_value);
    }
}

/// Converts a `ScalarValue` to its plain display string (no type annotations).
///
/// As Spark outputs it: the value alone, no quotes around strings, no type prefix.
fn scalar_to_display_string(scalar: &ScalarValue) -> String {
    match scalar {
        ScalarValue::Utf8(Some(s))
        | ScalarValue::LargeUtf8(Some(s))
        | ScalarValue::Utf8View(Some(s)) => s.clone(),
        ScalarValue::Boolean(Some(b)) => b.to_string(),
        ScalarValue::Int8(Some(v)) => v.to_string(),
        ScalarValue::Int16(Some(v)) => v.to_string(),
        ScalarValue::Int32(Some(v)) => v.to_string(),
        ScalarValue::Int64(Some(v)) => v.to_string(),
        ScalarValue::UInt8(Some(v)) => v.to_string(),
        ScalarValue::UInt16(Some(v)) => v.to_string(),
        ScalarValue::UInt32(Some(v)) => v.to_string(),
        ScalarValue::UInt64(Some(v)) => v.to_string(),
        ScalarValue::Float32(Some(v)) => format_float32(*v),
        ScalarValue::Float64(Some(v)) => format_float64(*v),
        ScalarValue::Binary(Some(v))
        | ScalarValue::LargeBinary(Some(v))
        | ScalarValue::BinaryView(Some(v))
        | ScalarValue::FixedSizeBinary(_, Some(v)) => format_binary(v),
        ScalarValue::Decimal128(Some(v), _, scale) => {
            // Format as fixed-point decimal, e.g. 999 with scale 2 → "9.99"
            if *scale == 0 {
                v.to_string()
            } else {
                let factor = 10i128.pow(*scale as u32);
                let abs_val = v.abs();
                let int_part = abs_val / factor;
                let frac_part = abs_val % factor;
                let sign = if *v < 0 { "-" } else { "" };
                format!(
                    "{sign}{int_part}.{frac_part:0>width$}",
                    width = *scale as usize
                )
            }
        }
        // Null of any type, or unhandled complex types (List, Map, Struct) returns empty string
        // Complex types are not natively supported in CSV serialization per Spark's behaviour
        _ => String::new(),
    }
}

fn format_binary(value: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";

    let mut output = String::from("[");
    for (i, byte) in value.iter().enumerate() {
        if i > 0 {
            output.push(' ');
        }
        output.push(HEX[(byte >> 4) as usize] as char);
        output.push(HEX[(byte & 0x0f) as usize] as char);
    }
    output.push(']');
    output
}

fn format_float32(value: f32) -> String {
    if value.is_nan() {
        "NaN".to_string()
    } else if value.is_infinite() {
        if value.is_sign_positive() {
            "Infinity".to_string()
        } else {
            "-Infinity".to_string()
        }
    } else {
        value.to_string()
    }
}

fn format_float64(value: f64) -> String {
    if value.is_nan() {
        "NaN".to_string()
    } else if value.is_infinite() {
        if value.is_sign_positive() {
            "Infinity".to_string()
        } else {
            "-Infinity".to_string()
        }
    } else {
        value.to_string()
    }
}

/// Reads a single-character CSV option. `validate_options` already rejects a value longer than one
/// character (with Spark's message), so an empty value maps to `'\0'` and anything else to its
/// first character; this never has to error.
fn parse_char_option(value: Option<&str>, default: char) -> char {
    match value {
        None => default,
        Some(value) => value.chars().next().unwrap_or('\0'),
    }
}

/// Applies Spark CSV writer-style field preparation and quoting:
/// - leading/trailing whitespace is trimmed by default
/// - empty strings use `emptyValue`, which defaults to `""`
/// - fields are quoted for separator/newline, `quoteAll`, or quote characters when escaping is
///   enabled
/// - quote and escape characters are escaped after quoting, even when quoting was forced by
///   another reason
/// - NULL fields are handled upstream and never reach here
fn write_csv_field(value: &str, options: &SparkToCsvOptions) -> String {
    let value = trim_csv_field(value, options);
    if value.is_empty() {
        write_csv_replacement(&options.empty_value, options)
    } else {
        quote_csv_field(value, options)
    }
}

fn write_csv_null_field(options: &SparkToCsvOptions) -> String {
    write_csv_replacement(&options.null_value, options)
}

fn write_csv_replacement(value: &str, options: &SparkToCsvOptions) -> String {
    let value = trim_csv_field(value, options);
    let quoted_empty = format!("{}{}", options.quote, options.quote);
    if value == quoted_empty {
        return value.to_string();
    }
    quote_csv_field(value, options)
}

fn trim_csv_field<'a>(mut value: &'a str, options: &SparkToCsvOptions) -> &'a str {
    if options.ignore_leading_whitespace {
        value = value.trim_start();
    }
    if options.ignore_trailing_whitespace {
        value = value.trim_end();
    }
    value
}

fn quote_csv_field(value: &str, options: &SparkToCsvOptions) -> String {
    let contains_quote = value.contains(options.quote);
    let needs_quoting = options.quote_all
        || value.contains(&options.sep)
        || value.contains('\n')
        || value.contains('\r')
        || (options.escape_quotes && contains_quote);

    if needs_quoting {
        let mut output = String::with_capacity(value.len() + 2);
        output.push(options.quote);
        for ch in value.chars() {
            if ch == options.quote || ch == options.escape {
                output.push(options.escape);
            }
            output.push(ch);
        }
        output.push(options.quote);
        output
    } else {
        value.to_string()
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests;
