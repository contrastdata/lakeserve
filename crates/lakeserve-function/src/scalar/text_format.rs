//! Schema and option handling shared by the JSON, XML and CSV functions.

use std::str::FromStr;
use std::sync::Arc;

use chrono::{NaiveDate, NaiveTime};
use chrono_tz::Tz;
use datafusion::arrow::array::{Array, MapArray, StringArray, StructArray};
use datafusion::arrow::datatypes::{DataType, Date32Type, Field, Fields, IntervalUnit, TimeUnit};
use datafusion_common::{DataFusionError, Result, ScalarValue, exec_err, not_impl_err, plan_err};
use lakeserve_common::spec::{
    self, ARROW_LIST_FIELD_NAME, ARROW_MAP_FIELD_NAME, ARROW_MAP_KEY_FIELD_NAME,
    ARROW_MAP_VALUE_FIELD_NAME,
};
use lakeserve_common_datafusion::variant::variant_metadata_field;
use lakeserve_sql_analyzer::data_type::from_ast_data_type;
use lakeserve_sql_analyzer::parser as lakeserve_parser;

use crate::scalar::datetime::format::DateTimeFormat;
use crate::scalar::datetime::spark_date::SparkDate;
use crate::scalar::datetime::spark_timestamp::TimestampParser;
use crate::scalar::datetime::timestamp_parser::{
    PLAIN_DATE_PATTERN, parse_timestamp_string, plain_date,
};

/// The function whose schema argument is converted to an Arrow type.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SchemaReader {
    Json,
    Xml,
    Csv,
}

impl SchemaReader {
    fn name(self) -> &'static str {
        match self {
            Self::Json => "from_json",
            Self::Xml => "from_xml",
            Self::Csv => "from_csv",
        }
    }
}

/// The schema argument of `from_json` or `from_csv`, which must be a string literal.
pub(crate) fn schema_literal<'a>(
    scalar_arguments: &[Option<&'a ScalarValue>],
    reader: SchemaReader,
) -> Result<&'a str> {
    let name = reader.name();
    let Some(schema) = scalar_arguments.get(1).copied() else {
        return plan_err!(
            "`{name}` function requires 2 or 3 arguments, got {}",
            scalar_arguments.len()
        );
    };
    match schema {
        Some(
            ScalarValue::Utf8(Some(s))
            | ScalarValue::LargeUtf8(Some(s))
            | ScalarValue::Utf8View(Some(s)),
        ) => Ok(s.as_str()),
        _ => plan_err!("`{name}` function requires the schema argument to be a string literal"),
    }
}

/// Parses a DDL schema that is either a full type (`STRUCT<...>`, `ARRAY<INT>`, `MAP<...>`) or a
/// bare field list such as `a INT, b DOUBLE`, which becomes a struct.
pub(crate) fn parse_ddl_schema(
    schema: &str,
    session_timezone: &str,
    reader: SchemaReader,
) -> Result<DataType> {
    let schema = schema.trim();
    let ast = lakeserve_parser::parse_data_type(schema)
        .or_else(|_| lakeserve_parser::parse_data_type(&format!("STRUCT<{schema}>")))
        .map_err(|e| DataFusionError::Plan(format!("Failed to parse schema '{schema}': {e}")))?;
    let spec_dt = from_ast_data_type(ast)
        .map_err(|e| DataFusionError::Plan(format!("Failed to analyze schema '{schema}': {e}")))?;
    spec_to_arrow_data_type(&spec_dt, session_timezone, reader)
}

/// Parses the name of a type.
pub(crate) fn parse_ddl_type(
    name: &str,
    session_timezone: &str,
    reader: SchemaReader,
) -> Result<DataType> {
    let spec_dt = lakeserve_parser::parse_data_type(name.trim())
        .and_then(from_ast_data_type)
        .map_err(|e| DataFusionError::Plan(format!("Failed to parse type '{name}': {e}")))?;
    spec_to_arrow_data_type(&spec_dt, session_timezone, reader)
}

/// Converts a type of a schema argument to the Arrow type the reader builds.
///
/// `from_json` and `from_xml` read a day-time interval as a microsecond duration and accept
/// geospatial, variant and user-defined types; `from_csv` keeps `Interval(DayTime)` and rejects
/// those types.
pub(crate) fn spec_to_arrow_data_type(
    dt: &spec::DataType,
    session_timezone: &str,
    reader: SchemaReader,
) -> Result<DataType> {
    use spec::DataType as SDT;

    fn to_time_unit(unit: &spec::TimeUnit) -> TimeUnit {
        match unit {
            spec::TimeUnit::Second => TimeUnit::Second,
            spec::TimeUnit::Millisecond => TimeUnit::Millisecond,
            spec::TimeUnit::Microsecond => TimeUnit::Microsecond,
            spec::TimeUnit::Nanosecond => TimeUnit::Nanosecond,
        }
    }

    let csv = reader == SchemaReader::Csv;
    match dt {
        SDT::Null => Ok(DataType::Null),
        SDT::Boolean => Ok(DataType::Boolean),
        SDT::Int8 => Ok(DataType::Int8),
        SDT::Int16 => Ok(DataType::Int16),
        SDT::Int32 => Ok(DataType::Int32),
        SDT::Int64 => Ok(DataType::Int64),
        SDT::UInt8 => Ok(DataType::UInt8),
        SDT::UInt16 => Ok(DataType::UInt16),
        SDT::UInt32 => Ok(DataType::UInt32),
        SDT::UInt64 => Ok(DataType::UInt64),
        SDT::Float16 => Ok(DataType::Float16),
        SDT::Float32 => Ok(DataType::Float32),
        SDT::Float64 => Ok(DataType::Float64),
        SDT::Binary | SDT::ConfiguredBinary => Ok(DataType::Binary),
        SDT::FixedSizeBinary { size } => Ok(DataType::FixedSizeBinary(*size)),
        SDT::LargeBinary => Ok(DataType::LargeBinary),
        SDT::BinaryView => Ok(DataType::BinaryView),
        SDT::Utf8 | SDT::ConfiguredUtf8 { .. } => Ok(DataType::Utf8),
        SDT::LargeUtf8 => Ok(DataType::LargeUtf8),
        SDT::Utf8View => Ok(DataType::Utf8View),
        SDT::Date32 => Ok(DataType::Date32),
        SDT::Date64 => Ok(DataType::Date64),
        SDT::Timestamp {
            time_unit,
            timestamp_type,
        } => Ok(DataType::Timestamp(
            to_time_unit(time_unit),
            match timestamp_type {
                spec::TimestampType::Configured | spec::TimestampType::WithLocalTimeZone => {
                    Some(Arc::from(session_timezone))
                }
                spec::TimestampType::WithoutTimeZone => None,
            },
        )),
        SDT::Time32 { time_unit: u } => Ok(DataType::Time32(to_time_unit(u))),
        SDT::Time64 { time_unit: u } => Ok(DataType::Time64(to_time_unit(u))),
        SDT::Duration { time_unit: u } => Ok(DataType::Duration(to_time_unit(u))),
        SDT::Interval { interval_unit, .. } => match interval_unit {
            spec::IntervalUnit::YearMonth => Ok(DataType::Interval(IntervalUnit::YearMonth)),
            spec::IntervalUnit::DayTime if csv => Ok(DataType::Interval(IntervalUnit::DayTime)),
            spec::IntervalUnit::DayTime => Ok(DataType::Duration(TimeUnit::Microsecond)),
            spec::IntervalUnit::MonthDayNano => Ok(DataType::Interval(IntervalUnit::MonthDayNano)),
        },
        SDT::Decimal128 { precision, scale } => Ok(DataType::Decimal128(*precision, *scale)),
        SDT::Decimal256 { precision, scale } => Ok(DataType::Decimal256(*precision, *scale)),
        SDT::List {
            data_type,
            nullable,
        } => Ok(DataType::List(Arc::new(Field::new(
            ARROW_LIST_FIELD_NAME,
            spec_to_arrow_data_type(data_type.as_ref(), session_timezone, reader)?,
            *nullable,
        )))),
        SDT::FixedSizeList {
            data_type,
            nullable,
            length,
        } => Ok(DataType::FixedSizeList(
            Arc::new(Field::new(
                ARROW_LIST_FIELD_NAME,
                spec_to_arrow_data_type(data_type.as_ref(), session_timezone, reader)?,
                *nullable,
            )),
            *length,
        )),
        SDT::LargeList {
            data_type,
            nullable,
        } => Ok(DataType::LargeList(Arc::new(Field::new(
            ARROW_LIST_FIELD_NAME,
            spec_to_arrow_data_type(data_type.as_ref(), session_timezone, reader)?,
            *nullable,
        )))),
        SDT::Struct { fields } => {
            let mut out: Vec<Arc<Field>> = Vec::with_capacity(fields.len());
            for f in fields.iter() {
                out.push(Arc::new(Field::new(
                    f.name.clone(),
                    spec_to_arrow_data_type(&f.data_type, session_timezone, reader)?,
                    f.nullable,
                )));
            }
            Ok(DataType::Struct(Fields::from(out)))
        }
        SDT::Map {
            key_type,
            value_type,
            value_type_nullable,
            keys_sorted,
        } => {
            let fields = Fields::from(vec![
                Arc::new(Field::new(
                    ARROW_MAP_KEY_FIELD_NAME,
                    spec_to_arrow_data_type(key_type.as_ref(), session_timezone, reader)?,
                    false,
                )),
                Arc::new(Field::new(
                    ARROW_MAP_VALUE_FIELD_NAME,
                    spec_to_arrow_data_type(value_type.as_ref(), session_timezone, reader)?,
                    *value_type_nullable,
                )),
            ]);
            Ok(DataType::Map(
                Arc::new(Field::new(
                    ARROW_MAP_FIELD_NAME,
                    DataType::Struct(fields),
                    false,
                )),
                *keys_sorted,
            ))
        }
        SDT::Geometry { .. } | SDT::Geography { .. } if !csv => Ok(DataType::Binary),
        SDT::Variant if !csv => Ok(DataType::Struct(Fields::from(vec![
            Arc::new(variant_metadata_field(DataType::Binary, false)),
            Arc::new(Field::new("value", DataType::Binary, false)),
        ]))),
        SDT::UserDefined { sql_type, .. } if !csv => {
            spec_to_arrow_data_type(sql_type.as_ref(), session_timezone, reader)
        }
        other => Err(DataFusionError::Plan(format!(
            "Unsupported data type in {} schema: {other:?}",
            reader.name()
        ))),
    }
}

/// Parses a built-in default pattern, which is a valid constant.
#[expect(clippy::expect_used)]
pub(crate) fn default_parsing_format(pattern: &'static str) -> DateTimeFormat {
    DateTimeFormat::for_parsing(pattern).expect("default format should be valid")
}

/// Whether a type has a VARIANT in it.
pub(crate) fn has_variant(data_type: &DataType) -> bool {
    let fields = match data_type {
        DataType::Struct(fields) => fields,
        DataType::List(field) | DataType::Map(field, _) => return has_variant(field.data_type()),
        _ => return false,
    };
    let required = |name| {
        fields.iter().any(|field| {
            field.name() == name && field.data_type() == &DataType::Binary && !field.is_nullable()
        })
    };
    fields.len() == 2 && required("metadata") && required("value")
        || fields.iter().any(|field| has_variant(field.data_type()))
}

/// Any value can be missing, so Spark ignores that a schema declares it without NULLs.
pub(crate) fn nullable(data_type: &DataType) -> DataType {
    let field = |field: &Field| {
        let data_type = nullable(field.data_type());
        Arc::new(field.clone().with_data_type(data_type).with_nullable(true))
    };
    match data_type {
        DataType::List(item) => DataType::List(field(item)),
        DataType::Struct(fields) => {
            DataType::Struct(fields.iter().map(|item| field(item)).collect())
        }
        DataType::Map(entries, sorted) => {
            let DataType::Struct(fields) = entries.data_type() else {
                return data_type.clone();
            };
            let fields = fields.iter().enumerate().map(|(at, item)| match at {
                0 => Arc::clone(item),
                _ => field(item),
            });
            let entries = entries
                .as_ref()
                .clone()
                .with_data_type(DataType::Struct(fields.collect()));
            DataType::Map(Arc::new(entries), *sorted)
        }
        other => other.clone(),
    }
}

/// The options of a reader, whose names are looked up without regard to case as in Spark.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub(crate) struct TextOptions(Vec<(String, String)>);

impl TextOptions {
    pub(crate) fn new(options: Vec<(String, String)>) -> Self {
        Self(options)
    }

    /// The options in the first row of the argument of a function. One that is NULL counts as
    /// absent.
    pub(crate) fn from_map(options: Option<&MapArray>) -> Self {
        let options = options.filter(|options| !options.is_empty());
        let entries = options.map(|options| options.value(0));
        let strings = |entries: &StructArray, name| {
            let column = entries.column_by_name(name)?;
            column.as_any().downcast_ref::<StringArray>().cloned()
        };
        let columns = entries.and_then(|entries| {
            let keys = strings(&entries, ARROW_MAP_KEY_FIELD_NAME)?;
            Some((keys, strings(&entries, ARROW_MAP_VALUE_FIELD_NAME)?))
        });
        let Some((keys, values)) = columns else {
            return Self::default();
        };
        let entries = keys.iter().zip(values.iter());
        let entries = entries.filter_map(|(key, value)| Some((key?.into(), value?.into())));
        Self(entries.collect())
    }

    pub(crate) fn entries(&self) -> &[(String, String)] {
        &self.0
    }

    pub(crate) fn get(&self, key: &str) -> Option<&str> {
        let mut options = self.0.iter();
        options
            .find(|(name, _)| name.eq_ignore_ascii_case(key))
            .map(|(_, value)| value.as_str())
    }

    /// What ends a line of a file, or `None` for any of Java's line ends.
    pub(crate) fn line_separator(&self) -> Option<u8> {
        match self.get("lineSep")?.as_bytes() {
            [separator] => Some(*separator),
            _ => None,
        }
    }

    /// Checks the options that say how files of a format are divided into lines.
    pub(crate) fn check_text_of_files(&self, format: &str) -> Result<()> {
        self.check_encoding_of_files()?;
        if let Some(separator) = self.get("lineSep")
            && !(separator.len() == 1 || separator == "\r\n")
        {
            return not_impl_err!(
                "the line separator {separator:?} of {format} files. It is one ASCII character"
            );
        }
        Ok(())
    }

    /// Checks the character set of files.
    pub(crate) fn check_encoding_of_files(&self) -> Result<()> {
        if let Some(encoding) = self.get("encoding").or(self.get("charset"))
            && !["UTF-8", "UTF8", "US-ASCII"]
                .iter()
                .any(|name| encoding.eq_ignore_ascii_case(name))
        {
            return not_impl_err!("files in the encoding {encoding}. Files are in UTF-8");
        }
        Ok(())
    }

    /// An option that is `true` or `false`.
    pub(crate) fn flag(&self, key: &str, default: bool) -> Result<bool> {
        match self.get(key).map(str::to_ascii_lowercase).as_deref() {
            None => Ok(default),
            Some("true") => Ok(true),
            Some("false") => Ok(false),
            Some(value) => exec_err!("Invalid boolean value `{value}` for option `{key}`"),
        }
    }
}

/// How to treat a row that is malformed or has a value of another type.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ReadMode {
    /// Fail, rather than return NULL.
    pub(crate) fail_fast: bool,
    /// Leave the row out. Only files can be read so, as a function returns a value for each row.
    pub(crate) drop: bool,
    /// The name of the field that takes the text of the row.
    pub(crate) corrupt_record: String,
}

impl ReadMode {
    pub(crate) const DEFAULT_CORRUPT_RECORD: &'static str = "_corrupt_record";

    /// The mode of a function.
    pub(crate) fn try_new(options: &TextOptions, function: &str) -> Result<Self> {
        let mode = Self::of_files(options);
        match options.get("mode").map(str::to_uppercase).as_deref() {
            None | Some("PERMISSIVE" | "FAILFAST") => Ok(mode),
            Some(other) => exec_err!(
                "`{function}` function doesn't support the {other} mode. Acceptable modes are PERMISSIVE and FAILFAST."
            ),
        }
    }

    /// The mode of a read of files. As in Spark, any other word means `PERMISSIVE`.
    pub(crate) fn of_files(options: &TextOptions) -> Self {
        let mode = options.get("mode").unwrap_or_default();
        Self {
            fail_fast: mode.eq_ignore_ascii_case("FAILFAST"),
            drop: mode.eq_ignore_ascii_case("DROPMALFORMED"),
            corrupt_record: options
                .get("columnNameOfCorruptRecord")
                .unwrap_or(Self::DEFAULT_CORRUPT_RECORD)
                .to_string(),
        }
    }
}

/// How the values of `from_json`, `from_csv` and `from_xml` are written as text.
pub(crate) struct TextFormats {
    date: Option<DateTimeFormat>,
    /// Whether `date` is the format of [`plain_date`].
    plain_dates: bool,
    timestamp: Option<DateTimeFormat>,
    timestamp_ntz: Option<DateTimeFormat>,
    session: TimestampParser,
}

impl TextFormats {
    /// The option `timeZone` takes the place of the session time zone.
    pub(crate) fn try_new(options: &TextOptions, session_timezone: &str) -> Result<Self> {
        let format = |key| {
            let pattern = options.get(key);
            pattern.map(DateTimeFormat::for_parsing).transpose()
        };
        let timezone = options.get("timeZone").unwrap_or(session_timezone);
        Ok(Self {
            date: format("dateFormat")?,
            plain_dates: options.get("dateFormat") == Some(PLAIN_DATE_PATTERN),
            timestamp: format("timestampFormat")?,
            timestamp_ntz: format("timestampNTZFormat")?,
            session: TimestampParser::Ltz {
                default_timezone: timezone.to_string(),
            },
        })
    }

    /// Sets the format of dates when no option does.
    pub(crate) fn or_date_format(mut self, pattern: &'static str) -> Self {
        if self.date.is_none() {
            self.date = Some(default_parsing_format(pattern));
            self.plain_dates = pattern == PLAIN_DATE_PATTERN;
        }
        self
    }

    /// The days since the epoch of a date, which is written as in a cast unless there is a format.
    pub(crate) fn date(&self, text: &str) -> Option<i32> {
        match &self.date {
            Some(_)
                if self.plain_dates
                    && let Some(date) = plain_date(text) =>
            {
                Some(Date32Type::from_naive_date(date))
            }
            Some(format) => format
                .parse_date_value(text)
                .ok()
                .map(Date32Type::from_naive_date),
            None => SparkDate::string_to_date32(text, true).ok().flatten(),
        }
    }

    /// As [`Self::date`], or a number of days, which Spark reads for its older versions when there
    /// is no format.
    pub(crate) fn date_or_days(&self, text: &str) -> Option<i32> {
        self.date(text).or_else(|| match &self.date {
            Some(_) => None,
            None => text.parse().ok(),
        })
    }

    /// The microseconds since the epoch of a timestamp, in the session time zone if it has none.
    pub(crate) fn timestamp(&self, text: &str) -> Option<i64> {
        Self::micros(&self.session, self.timestamp.as_ref(), text)
    }

    /// The microseconds of a timestamp without a time zone.
    pub(crate) fn timestamp_ntz(&self, text: &str) -> Option<i64> {
        // A cast ignores a time zone. The readers take the value for another type.
        if self.timestamp_ntz.is_none() && parse_timestamp_string(text)?.timezone.is_some() {
            return None;
        }
        Self::micros(&TimestampParser::Ntz, self.timestamp_ntz.as_ref(), text)
    }

    /// Whether a value of no known type is a timestamp.
    pub(crate) fn is_timestamp(&self, text: &str) -> bool {
        match self.timestamp {
            Some(_) => self.timestamp(text).is_some(),
            None => is_timestamp_string(text),
        }
    }

    fn micros(
        parser: &TimestampParser,
        format: Option<&DateTimeFormat>,
        text: &str,
    ) -> Option<i64> {
        match format {
            Some(format) => parser.formatted_string_to_microseconds(text, format, true),
            None => parser.string_to_microseconds(text, true),
        }
        .ok()
        .flatten()
    }
}

/// The maximum precision of Spark's `DecimalType`.
pub(crate) const MAX_DECIMAL_PRECISION: i64 = 38;

/// Validates a timezone string the way Spark's `getZoneId` does for the cases
/// that appear in JSON: `Z`, numeric offsets (`+02:00`, `-0800`), and IANA
/// region IDs (`America/Los_Angeles`).
fn is_valid_timezone(tz: &str) -> bool {
    let tz = tz.trim();
    if tz.is_empty() {
        return false;
    }
    if tz == "Z" || tz.eq_ignore_ascii_case("UTC") || tz.eq_ignore_ascii_case("GMT") {
        return true;
    }
    if let Some(offset) = tz.strip_prefix(['+', '-']) {
        let digits: String = offset.chars().filter(|c| *c != ':').collect();
        if digits.len() != offset.len() - offset.matches(':').count()
            || !digits.bytes().all(|b| b.is_ascii_digit())
        {
            return false;
        }
        let parse2 = |s: &str| s.parse::<u32>().ok();
        let (hours, minutes) = match digits.len() {
            2 => (parse2(&digits), Some(0)),
            4 => (parse2(&digits[0..2]), parse2(&digits[2..4])),
            6 => (parse2(&digits[0..2]), parse2(&digits[2..4])),
            _ => (None, None),
        };
        return match (hours, minutes) {
            (Some(h), Some(m)) => h <= 18 && m < 60,
            _ => false,
        };
    }
    tz.parse::<Tz>().is_ok()
}

/// Returns true if the string matches a timestamp/date that Spark's
/// `inferTimestamp` option would promote to `TIMESTAMP`. This is a faithful
/// port of Spark's `SparkDateTimeUtils.stringToTimestamp` (used for the default
/// `TIMESTAMP_LTZ` type), including year-only and time-only forms, fractional
/// seconds, and timezone suffixes, with range validation via `chrono`.
fn is_timestamp_string(s: &str) -> bool {
    let Some(parsed) = parse_timestamp_string(s) else {
        return false;
    };
    let (Ok(hour), Ok(minute), Ok(second)) = (
        u32::try_from(parsed.segments[3]),
        u32::try_from(parsed.segments[4]),
        u32::try_from(parsed.segments[5]),
    ) else {
        return false;
    };
    let micros = u32::try_from(parsed.segments[6]).unwrap_or(u32::MAX);
    if NaiveTime::from_hms_nano_opt(hour, minute, second, micros.saturating_mul(1000)).is_none() {
        return false;
    }
    if !parsed.just_time {
        let (Ok(year), Ok(month), Ok(day)) = (
            i32::try_from(parsed.segments[0]),
            u32::try_from(parsed.segments[1]),
            u32::try_from(parsed.segments[2]),
        ) else {
            return false;
        };
        if NaiveDate::from_ymd_opt(year, month, day).is_none() {
            return false;
        }
    }
    match &parsed.timezone {
        Some(tz) => is_valid_timezone(tz),
        None => true,
    }
}

/// The precision and the scale of a number as Java's `BigDecimal` reads it, or `None` if it is
/// not one.
pub(crate) fn decimal_digits(text: &str) -> Option<(i64, i64)> {
    let unsigned = text.strip_prefix(['+', '-']).unwrap_or(text);
    let (number, exponent) = match unsigned.split_once(['e', 'E']) {
        Some((number, exponent)) => {
            let digits = exponent.strip_prefix(['+', '-']).unwrap_or(exponent);
            if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
                return None;
            }
            let overflow = match exponent.starts_with('-') {
                true => i64::MIN / 2,
                false => i64::MAX / 2,
            };
            (number, exponent.parse().unwrap_or(overflow))
        }
        None => (unsigned, 0),
    };
    let (whole, fraction) = number.split_once('.').unwrap_or((number, ""));
    let mut digits = whole.bytes().chain(fraction.bytes());
    if whole.len() + fraction.len() == 0 || !digits.all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let zeros = whole.bytes().chain(fraction.bytes());
    let zeros = zeros.take_while(|&byte| byte == b'0').count();
    let precision = (whole.len() + fraction.len() - zeros).max(1) as i64;
    Some((precision, (fraction.len() as i64).saturating_sub(exponent)))
}

/// Whether Java's `String.trim` removes a character.
pub(crate) fn is_java_blank(c: char) -> bool {
    c <= ' '
}

/// The number that Java's `Double.parseDouble` reads from `text`, which may have whitespace around
/// it and a type suffix. Rust also reads names such as `inf`, which Java does not.
pub(crate) fn java_number<T: FromStr>(text: &str) -> Option<T> {
    let number = text.trim_matches(is_java_blank);
    if let "NaN" | "Infinity" = number.strip_prefix(['+', '-']).unwrap_or(number) {
        return number.parse().ok();
    }
    let number = number.strip_suffix(['d', 'D', 'f', 'F']).unwrap_or(number);
    let numeric = |byte| matches!(byte, b'0'..=b'9' | b'.' | b'+' | b'-' | b'e' | b'E');
    match number.bytes().all(numeric) {
        true => number.parse().ok(),
        false => None,
    }
}

/// As [`java_number`] for a DOUBLE.
pub(crate) fn java_double(text: &str) -> Option<f64> {
    short_decimal(text).or_else(|| java_number(text))
}

/// The number that a few digits write, with or without a point. Both the digits and the power of
/// ten are exact as a DOUBLE, so that their quotient is the nearest one to the number.
fn short_decimal(text: &str) -> Option<f64> {
    const MAX_DIGITS: usize = 15;
    const POWERS: [f64; MAX_DIGITS + 1] = [
        1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15,
    ];
    let (negative, number) = match text.as_bytes() {
        [b'-', number @ ..] => (true, number),
        number => (false, number),
    };
    if number.len() > MAX_DIGITS + 1 {
        return None;
    }
    let (mut digits, mut count, mut point) = (0_u64, 0, None);
    for byte in number {
        match byte {
            b'0'..=b'9' => {
                digits = digits * 10 + u64::from(byte - b'0');
                count += 1;
            }
            b'.' if point.is_none() => point = Some(count),
            _ => return None,
        }
    }
    if !(1..=MAX_DIGITS).contains(&count) {
        return None;
    }
    let value = digits as f64 / POWERS[count - point.unwrap_or(count)];
    Some(if negative { -value } else { value })
}

/// The unscaled value of a number as Java's `BigDecimal` reads it, rounded half up to `scale`.
/// `None` if it is not a number or has more digits than `precision`.
pub(crate) fn parse_decimal(text: &str, precision: u8, scale: i8) -> Option<i128> {
    let (negative, number) = match text.as_bytes() {
        [b'-', number @ ..] => (true, number),
        [b'+', number @ ..] => (false, number),
        number => (false, number),
    };
    let is_exponent = |byte: &u8| matches!(byte, b'e' | b'E');
    let (number, exponent) = match number.iter().position(is_exponent) {
        Some(at) => {
            let exponent = std::str::from_utf8(&number[at + 1..]).ok()?;
            (&number[..at], exponent.parse::<i32>().ok()?)
        }
        None => (number, 0),
    };
    let point = number.iter().position(|byte| *byte == b'.');
    let (whole, fraction) = match point {
        Some(at) => (&number[..at], &number[at + 1..]),
        None => (number, &[][..]),
    };
    if whole.is_empty() && fraction.is_empty() {
        return None;
    }
    let limit = 10_i128.checked_pow(u32::from(precision))?;
    // The digits to keep. The one after them decides the rounding.
    let mut kept = whole.len() as i64 + i64::from(exponent) + i64::from(scale);
    let mut round = false;
    let mut value = 0_i128;
    for byte in whole.iter().chain(fraction) {
        let digit = match byte {
            b'0'..=b'9' => i128::from(byte - b'0'),
            _ => return None,
        };
        // Past the limit only the syntax matters.
        if kept > 0 && value < limit {
            value = value.saturating_mul(10).saturating_add(digit);
        } else if kept == 0 {
            round = digit >= 5;
        }
        kept -= 1;
    }
    if kept > 0 && value != 0 {
        value = u32::try_from(kept)
            .ok()
            .and_then(|zeros| 10_i128.checked_pow(zeros))
            .and_then(|power| value.checked_mul(power))?;
    }
    value += i128::from(round);
    (value < limit).then_some(if negative { -value } else { value })
}

/// Looks up `key` in the first row of an options map, ignoring ASCII case; the first match wins
/// and a NULL value counts as absent.
pub(crate) fn find_option_ignore_case(map: &MapArray, key: &str) -> Option<String> {
    if map.is_empty() {
        return None;
    }
    let entries = map.value(0);
    let keys = entries
        .column_by_name(ARROW_MAP_KEY_FIELD_NAME)?
        .as_any()
        .downcast_ref::<StringArray>()?;
    let values = entries
        .column_by_name(ARROW_MAP_VALUE_FIELD_NAME)?
        .as_any()
        .downcast_ref::<StringArray>()?;
    for i in 0..keys.len() {
        if !keys.is_null(i) && keys.value(i).eq_ignore_ascii_case(key) {
            return if values.is_null(i) {
                None
            } else {
                Some(values.value(i).to_string())
            };
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{ArrayRef, StructArray};
    use datafusion::arrow::buffer::{OffsetBuffer, ScalarBuffer};
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};

    use super::*;

    fn options_map(
        keys: Vec<&str>,
        values: Vec<Option<&str>>,
        offsets: Vec<i32>,
    ) -> Result<MapArray> {
        let fields = Fields::from(vec![
            Field::new(ARROW_MAP_KEY_FIELD_NAME, DataType::Utf8, false),
            Field::new(ARROW_MAP_VALUE_FIELD_NAME, DataType::Utf8, true),
        ]);
        let columns: Vec<ArrayRef> = vec![
            Arc::new(StringArray::from(keys)),
            Arc::new(StringArray::from(values)),
        ];
        let entries = StructArray::try_new(fields.clone(), columns, None)?;
        Ok(MapArray::try_new(
            Arc::new(Field::new(
                ARROW_MAP_FIELD_NAME,
                DataType::Struct(fields),
                false,
            )),
            OffsetBuffer::new(ScalarBuffer::from(offsets)),
            entries,
            None,
            false,
        )?)
    }

    #[test]
    fn decimals_are_read_as_java_reads_them() {
        for (text, expected) in [
            ("1", Some(100)),
            ("-1.005", Some(-101)),
            ("1.015", Some(102)),
            ("1.0149999", Some(101)),
            ("999.994", Some(99999)),
            ("999.995", None),
            ("1000", None),
            ("+1.5", Some(150)),
            (".5", Some(50)),
            ("1.", Some(100)),
            ("1E-2", Some(1)),
            ("5e-3", Some(1)),
            ("1e-30", Some(0)),
            ("12e1", Some(12000)),
            ("0e500", Some(0)),
            ("1e999999999999", None),
            ("99999999999999999999999999999999999999999999999999", None),
            (
                "0.00000000000000000000000000000000000000000000000001",
                Some(0),
            ),
            ("", None),
            ("-", None),
            (".", None),
            ("1e", None),
            (" 1", None),
            ("1x", None),
            ("NaN", None),
        ] {
            assert_eq!(parse_decimal(text, 5, 2), expected, "{text}");
        }
        let largest = "9".repeat(38);
        assert_eq!(parse_decimal(&largest, 38, 0), largest.parse().ok());
        assert_eq!(parse_decimal(&format!("{largest}.5"), 38, 0), None);
        assert_eq!(parse_decimal(&format!("{largest}9"), 38, 0), None);
    }

    #[test]
    fn case_insensitive_option_lookup_reads_the_first_row() -> Result<()> {
        let map = options_map(
            vec!["Mode", "mode", "nullValue", "rowTag"],
            vec![Some("a"), Some("b"), None, Some("r")],
            vec![0, 3, 4],
        )?;
        assert_eq!(find_option_ignore_case(&map, "MODE"), Some("a".to_string()));
        assert_eq!(find_option_ignore_case(&map, "nullvalue"), None);
        assert_eq!(find_option_ignore_case(&map, "rowTag"), None);
        Ok(())
    }

    #[test]
    fn readers_differ_in_day_time_intervals_and_extension_types() -> Result<()> {
        let day_time = spec::DataType::Interval {
            interval_unit: spec::IntervalUnit::DayTime,
            start_field: None,
            end_field: None,
        };
        for reader in [SchemaReader::Json, SchemaReader::Xml] {
            assert_eq!(
                spec_to_arrow_data_type(&day_time, "UTC", reader)?,
                DataType::Duration(TimeUnit::Microsecond)
            );
            assert!(spec_to_arrow_data_type(&spec::DataType::Variant, "UTC", reader).is_ok());
        }
        assert_eq!(
            spec_to_arrow_data_type(&day_time, "UTC", SchemaReader::Csv)?,
            DataType::Interval(IntervalUnit::DayTime)
        );
        let Err(error) =
            spec_to_arrow_data_type(&spec::DataType::Variant, "UTC", SchemaReader::Csv)
        else {
            return plan_err!("from_csv accepted a variant column");
        };
        assert!(
            error
                .to_string()
                .contains("Unsupported data type in from_csv schema: Variant"),
            "{error}"
        );
        Ok(())
    }

    #[test]
    fn timestamp_inference_matches_spark() {
        // (input, expected) pairs verified against Spark 4.x JVM
        // (`schema_of_json(..., map('inferTimestamp','true'))`).
        let cases: &[(&str, bool)] = &[
            ("2024", true),
            ("2024-01", true),
            ("2024-01-02", true),
            ("2024-1-2", true),
            ("2024-01-02 03", true),
            ("2024-01-02 03:04", true),
            ("2024-01-02 03:04:05", true),
            ("2024-01-02T03:04:05", true),
            ("2024-01-02T03:04:05.1", true),
            ("2024-01-02 03:04:05.123", true),
            ("2024-01-02 03:04:05.123456789", true),
            ("2024-01-02T03:04:05.123456", true),
            ("2024-01-02T03:04:05Z", true),
            ("2024-01-02 03:04:05+02:00", true),
            ("2024-01-02 03:04:05-0800", true),
            ("2024-01-02 03:04:05 America/Los_Angeles", true),
            ("03:04:05", true),
            ("03:04", true),
            ("3:4:5", true),
            ("T03:04:05", true),
            (" 2024-01-02 03:04:05 ", true),
            ("-2024-01-02", true),
            ("2024-01-02 03:04:05.", true),
            // Rejected by Spark (inferred as STRING):
            ("2024-13-02", false),
            ("2024-01-32", false),
            ("2024/01/02", false),
            ("20240102", false),
            ("2024-01-02x", false),
            ("2024-01-02  03:04:05", false),
            ("2024-01-02 25:00:00", false),
            ("not-a-date", false),
            ("hello", false),
            ("", false),
            ("2024-01-02 03:04:05 Foo/Bar", false),
        ];
        for (input, expected) in cases {
            assert_eq!(
                is_timestamp_string(input),
                *expected,
                "mismatch for input {input:?}"
            );
        }
    }

    #[test]
    fn short_decimals_are_read_as_any_other() {
        let mut rng = StdRng::seed_from_u64(7);
        let mut short = 0;
        for _ in 0..200_000 {
            let length = rng.random_range(0..18);
            let mut text = (0..length)
                .map(|_| char::from(b'0' + rng.random_range(0..10)))
                .collect::<String>();
            for (one_in, character) in [(2, "."), (20, "."), (40, "e"), (40, "+"), (40, "d")] {
                if rng.random_range(0..one_in) == 0 {
                    let at = rng.random_range(0..=text.len());
                    text.insert_str(at, character);
                }
            }
            if rng.random_range(0..3) == 0 {
                text.insert(0, '-');
            }
            if let Some(value) = short_decimal(&text) {
                short += 1;
                let expected = java_number::<f64>(&text).map(f64::to_bits);
                assert_eq!(Some(value.to_bits()), expected, "{text:?}");
            }
        }
        assert!(short > 100_000);
    }
}
