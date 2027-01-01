use std::sync::Arc;

use datafusion::arrow::array::*;
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::*;
use datafusion::error::{DataFusionError, Result};
use datafusion_common::{exec_err, internal_err, plan_err};
use datafusion_expr::{
    ColumnarValue, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature,
};
use datafusion_expr_common::signature::Volatility;

use crate::functions_utils::make_scalar_function;
use crate::scalar::csv::options::{
    CsvFunction, options_of, parse_bool_option, reject_null_entries, separator, validate_options,
};
use crate::scalar::text_format::TextOptions;
use crate::scalar::value_text::{
    ColumnWriter, DateTimeFormats, WriteValue, decoded, list_elements, map_elements,
    required_plain_writer,
};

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

/// The options of `to_csv` and of writes of CSV files.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct SparkToCsvOptions {
    sep: String,
    quote: char,
    escape: char,
    /// Written before an escape character, if not itself.
    escape_escape: char,
    escape_quotes: bool,
    quote_all: bool,
    null_value: String,
    null_value_set: bool,
    empty_value: String,
    ignore_leading_whitespace: bool,
    ignore_trailing_whitespace: bool,
    formats: DateTimeFormats,
    timezone: Option<String>,
}

impl SparkToCsvOptions {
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

    pub(crate) fn try_new(options: &TextOptions, function: CsvFunction) -> Result<Self> {
        validate_options(options, function)?;

        let sep = separator(options)?;

        let quote = parse_char_option(options.get(Self::QUOTE_OPTION), Self::QUOTE_DEFAULT);
        let escape = parse_char_option(options.get(Self::ESCAPE_OPTION), Self::ESCAPE_DEFAULT);
        let escape_escape = options.get("charToEscapeQuoteEscaping");
        let escape_escape = escape_escape.and_then(|escape| escape.chars().next());
        let escape_escape = escape_escape.unwrap_or(escape);
        let escape_quotes = parse_bool_option(
            options.get(Self::ESCAPE_QUOTES_OPTION),
            Self::ESCAPE_QUOTES_OPTION,
            true,
        )?;
        let quote_all = parse_bool_option(
            options.get(Self::QUOTE_ALL_OPTION),
            Self::QUOTE_ALL_OPTION,
            false,
        )?;
        let null_value = options.get(Self::NULL_VALUE_OPTION);
        let null_value_set = null_value.is_some();
        let null_value = null_value.unwrap_or_default().to_string();
        let empty_value = options
            .get(Self::EMPTY_VALUE_OPTION)
            .unwrap_or(Self::EMPTY_VALUE_DEFAULT)
            .to_string();
        let ignore_leading_whitespace = parse_bool_option(
            options.get(Self::IGNORE_LEADING_WHITESPACE_OPTION),
            Self::IGNORE_LEADING_WHITESPACE_OPTION,
            true,
        )?;
        let ignore_trailing_whitespace = parse_bool_option(
            options.get(Self::IGNORE_TRAILING_WHITESPACE_OPTION),
            Self::IGNORE_TRAILING_WHITESPACE_OPTION,
            true,
        )?;

        Ok(Self {
            sep,
            quote,
            escape,
            escape_escape,
            escape_quotes,
            quote_all,
            null_value,
            null_value_set,
            empty_value,
            ignore_leading_whitespace,
            ignore_trailing_whitespace,
            formats: DateTimeFormats::try_new(|name| options.get(name).map(str::to_string))?,
            timezone: options.get("timeZone").map(str::to_string),
        })
    }
}

impl Default for SparkToCsvOptions {
    fn default() -> Self {
        Self {
            sep: Self::SEP_DEFAULT.to_string(),
            quote: Self::QUOTE_DEFAULT,
            escape: Self::ESCAPE_DEFAULT,
            escape_escape: Self::ESCAPE_DEFAULT,
            escape_quotes: true,
            quote_all: false,
            null_value: String::new(),
            null_value_set: false,
            empty_value: Self::EMPTY_VALUE_DEFAULT.to_string(),
            ignore_leading_whitespace: true,
            ignore_trailing_whitespace: true,
            formats: DateTimeFormats::default(),
            timezone: None,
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
            [DataType::Struct(_) | DataType::Null] => Ok(vec![arg_types[0].clone()]),
            [DataType::Struct(_) | DataType::Null, DataType::Map(_, _)] => {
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

    if args[0].data_type() == &DataType::Null {
        return Ok(new_null_array(&DataType::Utf8, args[0].len()));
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

    // Option values are validated lazily (inside `try_new`), so a bad option is not seen when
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
            SparkToCsvOptions::try_new(&options_of(Some(map)), CsvFunction::To)?
        } else {
            SparkToCsvOptions::default()
        }
    } else {
        SparkToCsvOptions::default()
    };

    let mut rows = CsvWriter::try_new(struct_array, &options, session_timezone)?;

    // Each row is written into the reused `text`, then appended once into the Arrow buffer. Only
    // the item count is reserved: the length is unknown up front, and the value buffer grows on
    // its own.
    let mut builder = StringBuilder::with_capacity(num_rows, 0);
    let mut text = String::new();
    for row in 0..num_rows {
        text.clear();
        if !struct_array.is_null(row) {
            rows.write(row, &mut text)?;
        }
        // Spark's writer has no text for a line without any.
        match text.is_empty() {
            true => builder.append_null(),
            false => builder.append_value(&text),
        }
    }
    Ok(Arc::new(builder.finish()))
}

/// Writes rows, whose columns are the fields of a struct.
pub(crate) struct CsvWriter<'a> {
    columns: Vec<ColumnWriter<'a>>,
    options: &'a SparkToCsvOptions,
    null: String,
    /// The bytes that a value without quotes may not have, or that start what it may not have.
    marks: [bool; 256],
    value: String,
}

impl<'a> CsvWriter<'a> {
    pub(crate) fn try_new(
        rows: &StructArray,
        options: &'a SparkToCsvOptions,
        session_timezone: &str,
    ) -> Result<Self> {
        let timezone = options.timezone.as_deref().unwrap_or(session_timezone);
        let mut null = String::new();
        options.push_replacement(&options.null_value, &mut null);
        let mut marks = [options.quote_all; 256];
        let mut quote = [0; 4];
        let quote = options.quote.encode_utf8(&mut quote);
        for text in [&options.sep, &*quote, "\n", "\r"] {
            if let Some(byte) = text.bytes().next() {
                marks[usize::from(byte)] = true;
            }
        }
        Ok(Self {
            columns: csv_writers(rows, options, timezone)?,
            options,
            null,
            marks,
            value: String::new(),
        })
    }

    /// Appends the text of a row.
    pub(crate) fn write(&mut self, row: usize, output: &mut String) -> Result<()> {
        for (index, column) in self.columns.iter().enumerate() {
            if index > 0 {
                output.push_str(&self.options.sep);
            }
            if column.is_null(row) {
                output.push_str(&self.null);
            } else {
                let start = output.len();
                column.write(row, output)?;
                if !self.is_plain(&output.as_bytes()[start..]) {
                    self.value.clear();
                    self.value.push_str(&output[start..]);
                    output.truncate(start);
                    self.options.push_field(&self.value, output);
                }
            }
        }
        Ok(())
    }

    /// Whether a value is written as it is: it has no marks, and no blanks around it.
    fn is_plain(&self, value: &[u8]) -> bool {
        let ends = [value.first(), value.last()];
        ends.iter().all(|end| end.is_some_and(u8::is_ascii_graphic))
            && !value.iter().any(|byte| self.marks[usize::from(*byte)])
    }
}

fn csv_writers<'a>(
    struct_array: &StructArray,
    options: &'a SparkToCsvOptions,
    session_timezone: &str,
) -> Result<Vec<ColumnWriter<'a>>> {
    struct_array
        .fields()
        .iter()
        .zip(struct_array.columns())
        .map(|(field, column)| csv_writer(column, field, options, session_timezone))
        .collect()
}

/// Writes the values of a column as Spark's `UnivocityGenerator` does, before any quoting.
///
/// `TIMESTAMP` values are those of the session's time zone, with its offset.
fn csv_writer<'a>(
    array: &ArrayRef,
    field: &Field,
    options: &'a SparkToCsvOptions,
    session_timezone: &str,
) -> Result<ColumnWriter<'a>> {
    let array = &decoded(array)?;
    let write: WriteValue<'a> = match array.data_type() {
        // No value is written.
        DataType::Null => Box::new(|_, _| Ok(())),
        DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView
        | DataType::FixedSizeBinary(_) => {
            let values = cast(array, &DataType::BinaryView)?.as_binary_view().clone();
            Box::new(move |index, output| {
                push_binary(values.value(index), output);
                Ok(())
            })
        }
        DataType::Struct(_) => {
            let columns = csv_writers(array.as_struct(), options, session_timezone)?;
            Box::new(move |index, output| {
                output.push('{');
                push_nested(
                    columns.iter().map(|column| (column, index)),
                    options,
                    output,
                )?;
                output.push('}');
                Ok(())
            })
        }
        DataType::Map(_, _) => {
            let elements = map_elements(array.as_map());
            let [keys, values] = elements.values;
            let keys = csv_writer(&keys.0, &keys.1, options, session_timezone)?;
            let values = csv_writer(&values.0, &values.1, options, session_timezone)?;
            Box::new(move |index, output| {
                output.push('{');
                for (position, entry) in (elements.range)(index).enumerate() {
                    if position > 0 {
                        output.push_str(", ");
                    }
                    keys.write_or(entry, "", output)?;
                    output.push_str(" ->");
                    if values.is_null(entry) {
                        append_nested_null(output, options);
                    } else {
                        output.push(' ');
                        values.write(entry, output)?;
                    }
                }
                output.push('}');
                Ok(())
            })
        }
        _ => match list_elements(array) {
            Some(elements) => {
                let (values, field) = elements.values;
                let values = csv_writer(&values, &field, options, session_timezone)?;
                Box::new(move |index, output| {
                    output.push('[');
                    let values = (elements.range)(index).map(|element| (&values, element));
                    push_nested(values, options, output)?;
                    output.push(']');
                    Ok(())
                })
            }
            None => required_plain_writer(
                SparkToCsv::TO_CSV_NAME,
                array,
                field,
                &options.formats,
                Some(session_timezone),
            )?,
        },
    };
    Ok(ColumnWriter::new(array, write))
}

/// Appends the values of an array or a struct.
fn push_nested<'w, 'a: 'w>(
    values: impl Iterator<Item = (&'w ColumnWriter<'a>, usize)>,
    options: &SparkToCsvOptions,
    output: &mut String,
) -> Result<()> {
    for (position, (column, index)) in values.enumerate() {
        if position > 0 {
            output.push(',');
        }
        if column.is_null(index) {
            append_nested_null(output, options);
        } else {
            if position > 0 {
                output.push(' ');
            }
            column.write(index, output)?;
        }
    }
    Ok(())
}

fn append_nested_null(output: &mut String, options: &SparkToCsvOptions) {
    if options.null_value_set {
        // Spark prefixes nested nullValue with a space, including first list/struct elements.
        output.push(' ');
        output.push_str(&options.null_value);
    }
}

fn push_binary(value: &[u8], output: &mut String) {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";

    output.push('[');
    for (i, byte) in value.iter().enumerate() {
        if i > 0 {
            output.push(' ');
        }
        output.push(HEX[(byte >> 4) as usize] as char);
        output.push(HEX[(byte & 0x0f) as usize] as char);
    }
    output.push(']');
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

impl SparkToCsvOptions {
    /// Appends a value as Spark's writer does:
    /// - leading/trailing whitespace is trimmed by default
    /// - empty strings use `emptyValue`, which defaults to `""`
    /// - fields are quoted for separator/newline, `quoteAll`, or quote characters when escaping is
    ///   enabled
    /// - quote and escape characters are escaped after quoting, even when quoting was forced by
    ///   another reason
    pub(crate) fn push_field(&self, value: &str, output: &mut String) {
        let trimmed = self.trim(value);
        if trimmed.is_empty() {
            self.push_replacement(&self.empty_value, output);
        } else {
            self.push_quoted(trimmed, output);
        }
    }

    /// Appends a row of strings.
    pub(crate) fn push_row<'a>(&self, values: impl Iterator<Item = &'a str>, output: &mut String) {
        for (index, value) in values.enumerate() {
            if index > 0 {
                output.push_str(&self.sep);
            }
            self.push_field(value, output);
        }
    }

    /// Appends the text that stands for a NULL or an empty string.
    fn push_replacement(&self, value: &str, output: &mut String) {
        let value = self.trim(value);
        let mut chars = value.chars();
        let quotes = (chars.next(), chars.next(), chars.next());
        if quotes == (Some(self.quote), Some(self.quote), None) {
            output.push_str(value);
        } else {
            self.push_quoted(value, output);
        }
    }

    fn trim<'a>(&self, mut value: &'a str) -> &'a str {
        if self.ignore_leading_whitespace {
            value = value.trim_start();
        }
        if self.ignore_trailing_whitespace {
            value = value.trim_end();
        }
        value
    }

    /// Whether a value is written in quotes.
    fn needs_quotes(&self, value: &str) -> bool {
        let separator = |value: &str| match self.sep.as_bytes() {
            [separator] => value.as_bytes().contains(separator),
            _ => value.contains(&self.sep),
        };
        self.quote_all
            || separator(value)
            || value.bytes().any(|byte| matches!(byte, b'\n' | b'\r'))
            || (self.escape_quotes && value.contains(self.quote))
    }

    /// Appends a value, in quotes if it needs them.
    fn push_quoted(&self, value: &str, output: &mut String) {
        if !self.needs_quotes(value) {
            output.push_str(value);
            return;
        }
        output.push(self.quote);
        for c in value.chars() {
            if c == self.quote {
                output.push(self.escape);
            } else if c == self.escape {
                output.push(self.escape_escape);
            }
            output.push(c);
        }
        output.push(self.quote);
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests;
