//! PostgreSQL's types: which one each Arrow type is sent as, and their text and binary forms,
//! both of results and of parameters.

use std::fmt::Write as _;
use std::sync::Arc;

use bytes::{BufMut, BytesMut};
use chrono::{
    DateTime, Datelike, MappedLocalTime, NaiveDate, NaiveDateTime, NaiveTime, Offset, TimeDelta,
    TimeZone, Utc,
};
use chrono_tz::Tz;
use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BinaryArray, BooleanArray, Date32Array, FixedSizeBinaryArray,
    Float32Array, Float64Array, GenericListArray, Int16Array, Int32Array, Int64Array,
    IntervalDayTimeArray, IntervalMonthDayNanoArray, IntervalYearMonthArray, OffsetSizeTrait,
    StringArray, StringBuilder, Time64MicrosecondArray, TimestampMicrosecondArray, UInt32Array,
};
use datafusion::arrow::buffer::NullBuffer;
use datafusion::arrow::compute::{CastOptions, cast_with_options};
use datafusion::arrow::datatypes::{
    ArrowNativeType, DataType, DurationMicrosecondType, DurationMillisecondType,
    DurationNanosecondType, DurationSecondType, Field, FieldRef, IntervalMonthDayNano,
    IntervalUnit, TimeUnit,
};
use datafusion::arrow::json::writer::{EncoderOptions, NullableEncoder, make_encoder};
use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};
use lakeserve_common_datafusion::variant::is_variant_storage_field;
use parquet_variant_compute::VariantArray;

use crate::error::{PgError, code};

/// The OIDs of the built-in types the endpoint uses.
pub(crate) mod oid {
    pub const BOOL: u32 = 16;
    pub const BYTEA: u32 = 17;
    pub const CHAR: u32 = 18;
    pub const NAME: u32 = 19;
    pub const INT8: u32 = 20;
    pub const INT2: u32 = 21;
    pub const INT4: u32 = 23;
    pub const REGPROC: u32 = 24;
    pub const TEXT: u32 = 25;
    pub const OID: u32 = 26;
    pub const JSON: u32 = 114;
    pub const FLOAT4: u32 = 700;
    pub const FLOAT8: u32 = 701;
    pub const UNKNOWN: u32 = 705;
    pub const BPCHAR: u32 = 1042;
    pub const VARCHAR: u32 = 1043;
    pub const DATE: u32 = 1082;
    pub const TIME: u32 = 1083;
    pub const TIMESTAMP: u32 = 1114;
    pub const TIMESTAMPTZ: u32 = 1184;
    pub const INTERVAL: u32 = 1186;
    pub const TIMETZ: u32 = 1266;
    pub const NUMERIC: u32 = 1700;
    pub const REGCLASS: u32 = 2205;
    pub const REGTYPE: u32 = 2206;
    pub const UUID: u32 = 2950;
    pub const JSONB: u32 = 3802;
    pub const TEXT_ARRAY: u32 = 1009;
}

/// What the catalog says of a built-in type.
pub(crate) struct TypeInfo {
    pub oid: u32,
    pub name: &'static str,
    pub len: i16,
    /// `typcategory`.
    pub category: char,
    /// The type of an array of it, or 0.
    pub array: u32,
    /// The type of its elements if it is an array, or 0.
    pub element: u32,
}

macro_rules! types {
    ($(($oid:expr, $name:expr, $len:expr, $cat:expr, $array:expr, $elem:expr)),* $(,)?) => {
        &[$(TypeInfo { oid: $oid, name: $name, len: $len, category: $cat, array: $array, element: $elem }),*]
    };
}

/// The built-in types, as `pg_type` lists them.
pub(crate) static TYPES: &[TypeInfo] = types![
    (16, "bool", 1, 'B', 1000, 0),
    (17, "bytea", -1, 'U', 1001, 0),
    (18, "char", 1, 'Z', 1002, 0),
    (19, "name", 64, 'S', 1003, 0),
    (20, "int8", 8, 'N', 1016, 0),
    (21, "int2", 2, 'N', 1005, 0),
    (22, "int2vector", -1, 'A', 1006, 21),
    (23, "int4", 4, 'N', 1007, 0),
    (24, "regproc", 4, 'N', 1008, 0),
    (25, "text", -1, 'S', 1009, 0),
    (26, "oid", 4, 'N', 1028, 0),
    (30, "oidvector", -1, 'A', 1013, 26),
    (114, "json", -1, 'U', 199, 0),
    (142, "xml", -1, 'U', 143, 0),
    (700, "float4", 4, 'N', 1021, 0),
    (701, "float8", 8, 'N', 1022, 0),
    (705, "unknown", -2, 'X', 0, 0),
    (1042, "bpchar", -1, 'S', 1014, 0),
    (1043, "varchar", -1, 'S', 1015, 0),
    (1082, "date", 4, 'D', 1182, 0),
    (1083, "time", 8, 'D', 1183, 0),
    (1114, "timestamp", 8, 'D', 1115, 0),
    (1184, "timestamptz", 8, 'D', 1185, 0),
    (1186, "interval", 16, 'T', 1187, 0),
    (1266, "timetz", 12, 'D', 1270, 0),
    (1700, "numeric", -1, 'N', 1231, 0),
    (2205, "regclass", 4, 'N', 2210, 0),
    (2206, "regtype", 4, 'N', 2211, 0),
    (2249, "record", -1, 'P', 2287, 0),
    (2277, "anyarray", -1, 'P', 0, 0),
    (2278, "void", 4, 'P', 0, 0),
    (2950, "uuid", 16, 'U', 2951, 0),
    (3802, "jsonb", -1, 'U', 3807, 0),
    (1000, "_bool", -1, 'A', 0, 16),
    (1001, "_bytea", -1, 'A', 0, 17),
    (1002, "_char", -1, 'A', 0, 18),
    (1003, "_name", -1, 'A', 0, 19),
    (1005, "_int2", -1, 'A', 0, 21),
    (1007, "_int4", -1, 'A', 0, 23),
    (1009, "_text", -1, 'A', 0, 25),
    (1014, "_bpchar", -1, 'A', 0, 1042),
    (1015, "_varchar", -1, 'A', 0, 1043),
    (1016, "_int8", -1, 'A', 0, 20),
    (1021, "_float4", -1, 'A', 0, 700),
    (1022, "_float8", -1, 'A', 0, 701),
    (1028, "_oid", -1, 'A', 0, 26),
    (1115, "_timestamp", -1, 'A', 0, 1114),
    (1182, "_date", -1, 'A', 0, 1082),
    (1183, "_time", -1, 'A', 0, 1083),
    (1185, "_timestamptz", -1, 'A', 0, 1184),
    (1187, "_interval", -1, 'A', 0, 1186),
    (1231, "_numeric", -1, 'A', 0, 1700),
    (199, "_json", -1, 'A', 0, 114),
    (2951, "_uuid", -1, 'A', 0, 2950),
    (3807, "_jsonb", -1, 'A', 0, 3802),
];

pub(crate) fn type_info(oid: u32) -> Option<&'static TypeInfo> {
    TYPES.iter().find(|t| t.oid == oid)
}

/// The SQL name of a type, as `format_type` gives it.
pub(crate) fn type_sql_name(oid: u32, modifier: i32) -> String {
    let base = match oid {
        oid::BOOL => "boolean",
        oid::INT2 => "smallint",
        oid::INT4 => "integer",
        oid::INT8 => "bigint",
        oid::FLOAT4 => "real",
        oid::FLOAT8 => "double precision",
        oid::VARCHAR => "character varying",
        oid::BPCHAR => "character",
        oid::TIMESTAMP => "timestamp without time zone",
        oid::TIMESTAMPTZ => "timestamp with time zone",
        oid::TIME => "time without time zone",
        oid::TIMETZ => "time with time zone",
        oid::CHAR => "\"char\"",
        oid::NUMERIC if numeric_typmod_parts(modifier).is_some() => {
            let (precision, scale) = numeric_typmod_parts(modifier).unwrap_or_default();
            return format!("numeric({precision},{scale})");
        }
        oid => match type_info(oid) {
            Some(info) if info.element != 0 => {
                return format!("{}[]", type_sql_name(info.element, modifier));
            }
            Some(info) => info.name,
            None => "unknown",
        },
    };
    base.to_string()
}

/// The type modifier of `numeric(precision, scale)`: PostgreSQL keeps the scale, which may be
/// negative, in the low 11 bits.
fn numeric_typmod(precision: u8, scale: i8) -> i32 {
    ((i32::from(precision) << 16) | (i32::from(scale) & 0x7ff)) + 4
}

/// The precision and scale of a `numeric` type modifier, if it has them.
pub(crate) fn numeric_typmod_parts(modifier: i32) -> Option<(i32, i32)> {
    let m = modifier.checked_sub(4).filter(|m| *m >= 0)?;
    Some(((m >> 16) & 0xffff, ((m & 0x7ff) ^ 0x400) - 0x400))
}

/// The field metadata key by which the catalog's schemas name the PostgreSQL type of a column
/// whose Arrow type alone does not tell it, such as `oid` or `name`.
pub(crate) const PG_TYPE_KEY: &str = "pg.type";

/// The PostgreSQL type that a column of `field` is sent as, and its type modifier.
pub(crate) fn pg_type_of(field: &Field) -> (u32, i32) {
    if let Some(name) = field.metadata().get(PG_TYPE_KEY)
        && let Some(info) = TYPES.iter().find(|t| t.name == name)
    {
        return (info.oid, -1);
    }
    if is_variant_storage_field(field) {
        return (oid::JSONB, -1);
    }
    if field.extension_type_name() == Some("arrow.uuid") {
        return (oid::UUID, -1);
    }
    pg_type_of_data_type(field.data_type())
}

fn pg_type_of_data_type(data_type: &DataType) -> (u32, i32) {
    match data_type {
        DataType::Boolean => (oid::BOOL, -1),
        DataType::Int8 | DataType::Int16 | DataType::UInt8 => (oid::INT2, -1),
        DataType::Int32 | DataType::UInt16 => (oid::INT4, -1),
        DataType::Int64 | DataType::UInt32 => (oid::INT8, -1),
        DataType::UInt64 => (oid::NUMERIC, -1),
        DataType::Float16 | DataType::Float32 => (oid::FLOAT4, -1),
        DataType::Float64 => (oid::FLOAT8, -1),
        DataType::Decimal32(p, s)
        | DataType::Decimal64(p, s)
        | DataType::Decimal128(p, s)
        | DataType::Decimal256(p, s) => (oid::NUMERIC, numeric_typmod(*p, *s)),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => (oid::TEXT, -1),
        DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView
        | DataType::FixedSizeBinary(_) => (oid::BYTEA, -1),
        DataType::Date32 | DataType::Date64 => (oid::DATE, -1),
        DataType::Time32(_) | DataType::Time64(_) => (oid::TIME, -1),
        DataType::Timestamp(_, None) => (oid::TIMESTAMP, -1),
        DataType::Timestamp(_, Some(_)) => (oid::TIMESTAMPTZ, -1),
        DataType::Duration(_) | DataType::Interval(_) => (oid::INTERVAL, -1),
        DataType::Dictionary(_, value) => pg_type_of_data_type(value),
        DataType::List(element)
        | DataType::LargeList(element)
        | DataType::FixedSizeList(element, _)
        | DataType::ListView(element)
        | DataType::LargeListView(element) => array_type_of(element).unwrap_or((oid::JSON, -1)),
        DataType::Struct(_) | DataType::Map(_, _) | DataType::Union(_, _) => (oid::JSON, -1),
        DataType::Null => (oid::TEXT, -1),
        _ => (oid::TEXT, -1),
    }
}

/// The array type of a list of `element`, with its elements' type modifier, if PostgreSQL has
/// one; lists of lists, structs and maps are sent as JSON.
fn array_type_of(element: &Field) -> Option<(u32, i32)> {
    let (element, modifier) = pg_type_of(element);
    let info = type_info(element)?;
    (info.element == 0 && info.array != 0 && element != oid::JSON && element != oid::JSONB)
        .then_some((info.array, modifier))
}

/// The length that a `RowDescription` gives for `oid`.
pub(crate) fn type_len(oid: u32) -> i16 {
    type_info(oid).map_or(-1, |info| info.len)
}
/// The Spark SQL type of a PostgreSQL type, as parameters and casts take it.
pub(crate) fn spark_type_of(oid: u32) -> String {
    match oid {
        oid::BOOL => "BOOLEAN".into(),
        oid::INT2 => "SMALLINT".into(),
        oid::INT4 => "INT".into(),
        oid::INT8 | oid::OID | oid::REGPROC => "BIGINT".into(),
        oid::FLOAT4 => "FLOAT".into(),
        oid::FLOAT8 => "DOUBLE".into(),
        oid::NUMERIC => "DECIMAL(38,10)".into(),
        oid::BYTEA => "BINARY".into(),
        oid::DATE => "DATE".into(),
        oid::TIME => "TIME".into(),
        oid::TIMESTAMP => "TIMESTAMP_NTZ".into(),
        oid::TIMESTAMPTZ => "TIMESTAMP".into(),
        oid::INTERVAL => "INTERVAL".into(),
        oid => match type_info(oid) {
            Some(info) if info.element != 0 => format!("ARRAY<{}>", spark_type_of(info.element)),
            _ => "STRING".into(),
        },
    }
}

/// The Spark SQL type that a quoted value is cast to before it is written into a column of
/// `data_type`, as PostgreSQL types such a value from its column; `None` for text columns and
/// types whose PostgreSQL text Spark does not read.
pub(crate) fn spark_cast_type(data_type: &DataType) -> Option<String> {
    Some(match data_type {
        DataType::Boolean => "BOOLEAN".into(),
        DataType::Int8 => "TINYINT".into(),
        DataType::Int16 => "SMALLINT".into(),
        DataType::Int32 => "INT".into(),
        DataType::Int64 => "BIGINT".into(),
        DataType::Float32 => "FLOAT".into(),
        DataType::Float64 => "DOUBLE".into(),
        DataType::Decimal128(precision, scale) => format!("DECIMAL({precision},{scale})"),
        DataType::Date32 => "DATE".into(),
        DataType::Timestamp(_, Some(_)) => "TIMESTAMP".into(),
        DataType::Timestamp(_, None) => "TIMESTAMP_NTZ".into(),
        _ => return None,
    })
}

/// How a session's values are written: the time zone of `timestamptz` values.
#[derive(Clone)]
pub(crate) struct EncodeContext {
    pub time_zone: Tz,
}

impl Default for EncodeContext {
    fn default() -> Self {
        Self {
            time_zone: chrono_tz::UTC,
        }
    }
}

/// The name of [`PgText`] in a PostgreSQL session.
pub(crate) const PG_TEXT: &str = "pg_text";

/// `pg_text(x, CAST(x AS STRING))`, PostgreSQL's text of `x`, which `x::text` gives: written as
/// the endpoint writes `x` in the text format, for the types whose text Spark's cast writes
/// otherwise (a `timestamptz` with its offset, an interval, an array, a float and a `bytea`),
/// and Spark's cast, its second argument, for the others. It is a function of PostgreSQL
/// sessions only, so Spark Connect and HTTP keep Spark's cast.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct PgText {
    signature: datafusion::logical_expr::Signature,
}

impl PgText {
    pub fn new() -> Self {
        Self {
            signature: datafusion::logical_expr::Signature::any(
                2,
                datafusion::logical_expr::Volatility::Immutable,
            ),
        }
    }

    /// Whether PostgreSQL writes a value of `data_type` as text otherwise than Spark's cast.
    fn written_otherwise(data_type: &DataType) -> bool {
        match data_type {
            DataType::Dictionary(_, value) => Self::written_otherwise(value),
            DataType::Timestamp(_, Some(_))
            | DataType::Interval(_)
            | DataType::Float16
            | DataType::Float32
            | DataType::Float64
            | DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView
            | DataType::List(_)
            | DataType::LargeList(_)
            | DataType::ListView(_)
            | DataType::LargeListView(_)
            | DataType::FixedSizeList(..) => true,
            _ => false,
        }
    }
}

impl datafusion::logical_expr::ScalarUDFImpl for PgText {
    fn name(&self) -> &str {
        PG_TEXT
    }

    fn signature(&self) -> &datafusion::logical_expr::Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> datafusion::common::Result<DataType> {
        Ok(arg_types.get(1).cloned().unwrap_or(DataType::Utf8))
    }

    fn simplify(
        &self,
        mut args: Vec<datafusion::logical_expr::Expr>,
        info: &datafusion::logical_expr::simplify::SimplifyContext,
    ) -> datafusion::common::Result<datafusion::logical_expr::simplify::ExprSimplifyResult> {
        use datafusion::logical_expr::simplify::ExprSimplifyResult;
        if args.len() == 2 && !Self::written_otherwise(&info.get_data_type(&args[0])?) {
            return Ok(ExprSimplifyResult::Simplified(args.swap_remove(1)));
        }
        Ok(ExprSimplifyResult::Original(args))
    }

    fn invoke_with_args(
        &self,
        args: datafusion::logical_expr::ScalarFunctionArgs,
    ) -> datafusion::common::Result<datafusion::logical_expr::ColumnarValue> {
        use datafusion::logical_expr::ColumnarValue;
        let (Some(value), Some(field)) = (args.args.first(), args.arg_fields.first()) else {
            return datafusion::common::exec_err!("{PG_TEXT} takes a value and its cast");
        };
        let scalar = matches!(value, ColumnarValue::Scalar(_));
        let array = value.to_array(args.number_rows)?;
        let time_zone = args
            .config_options
            .execution
            .time_zone
            .as_ref()
            .and_then(|zone| zone.as_str().parse::<Tz>().ok())
            .unwrap_or(chrono_tz::UTC);
        let texts = pg_texts(field, &array, &EncodeContext { time_zone })
            .map_err(|e| datafusion::common::DataFusionError::External(Box::new(e)))?;
        let texts = cast(&(Arc::new(texts) as ArrayRef), args.return_type())
            .map_err(|e| datafusion::common::DataFusionError::External(Box::new(e)))?;
        Ok(if scalar {
            ColumnarValue::Scalar(datafusion::common::ScalarValue::try_from_array(&texts, 0)?)
        } else {
            ColumnarValue::Array(texts)
        })
    }
}

/// The text of each value of `array`, a column of `field`, as the text format writes it.
fn pg_texts(
    field: &FieldRef,
    array: &ArrayRef,
    context: &EncodeContext,
) -> Result<StringArray, PgError> {
    let (oid, _) = pg_type_of(field);
    let encoder = ColumnEncoder::try_new(field, array, oid, false, context)?;
    let mut texts = StringBuilder::with_capacity(array.len(), array.len() * 8);
    let mut bytes = BytesMut::new();
    for row in 0..array.len() {
        if encoder.is_null(row) {
            texts.append_null();
            continue;
        }
        bytes.clear();
        encoder.write(row, &mut bytes)?;
        texts.append_value(String::from_utf8_lossy(&bytes));
    }
    Ok(texts.finish())
}

/// Days from 1970-01-01 to PostgreSQL's epoch, 2000-01-01.
const PG_EPOCH_DAYS: i32 = 10_957;
/// Microseconds from 1970-01-01 to 2000-01-01.
const PG_EPOCH_MICROS: i64 = 946_684_800_000_000;

/// Microseconds in a day, an hour and a minute.
const DAY_MICROS: i64 = 86_400_000_000;
const HOUR_MICROS: i64 = 3_600_000_000;
const MINUTE_MICROS: i64 = 60_000_000;
/// The first day of PostgreSQL's dates, 4714-11-24 BC, and the day after their last,
/// 5874898-01-01, in days from 1970-01-01.
const DATE_MIN_UNIX_DAYS: i64 = -2_440_588;
const DATE_END_UNIX_DAYS: i64 = 2_145_042_906;
/// The first instant of PostgreSQL's timestamps, 4714-11-24 00:00 BC, in microseconds from
/// 1970-01-01. Every later 64-bit count of microseconds is before their end.
const TIMESTAMP_MIN_UNIX_MICROS: i64 = -210_866_803_200_000_000;
/// The most elements a binary array parameter may have.
const MAX_ARRAY_PARAM_ELEMENTS: usize = 1 << 20;

/// SQLSTATEs that only this module raises.
const CHARACTER_NOT_IN_REPERTOIRE: &str = "22021";
const INTERVAL_FIELD_OVERFLOW: &str = "22015";
const PROGRAM_LIMIT_EXCEEDED: &str = "54000";

fn too_many_elements() -> PgError {
    PgError::new(
        PROGRAM_LIMIT_EXCEEDED,
        format!("arrays of more than {MAX_ARRAY_PARAM_ELEMENTS} elements are not supported"),
    )
}

fn date_out_of_range() -> PgError {
    PgError::new(code::DATETIME_FIELD_OVERFLOW, "date out of range")
}

fn timestamp_out_of_range() -> PgError {
    PgError::new(code::DATETIME_FIELD_OVERFLOW, "timestamp out of range")
}

fn interval_out_of_range() -> PgError {
    PgError::new(INTERVAL_FIELD_OVERFLOW, "interval out of range")
}

fn nul_in_text() -> PgError {
    PgError::new(
        CHARACTER_NOT_IN_REPERTOIRE,
        "invalid byte sequence for encoding \"UTF8\": 0x00",
    )
    .with_hint("PostgreSQL's text cannot hold a NUL character; send such values as bytea")
}

/// Fails if `text` holds a NUL, which PostgreSQL's text cannot, and a client reading it as a C
/// string would cut short.
fn reject_nul(text: &str) -> Result<&str, PgError> {
    if text.as_bytes().contains(&0) {
        Err(nul_in_text())
    } else {
        Ok(text)
    }
}

/// A column of a batch, ready to write its values in one format.
pub(crate) struct ColumnEncoder {
    values: Values,
    binary: bool,
}

enum Values {
    Null,
    Bool(BooleanArray),
    Int16(Int16Array),
    Int32(Int32Array),
    Int64(Int64Array),
    Oid(UInt32Array),
    Float32(Float32Array),
    Float64(Float64Array),
    /// Text, and values sent by their text in both formats: `numeric` and JSON.
    Text(StringArray, TextKind),
    Bytes(BinaryArray),
    Date(Date32Array),
    Time(Time64MicrosecondArray),
    Timestamp(TimestampMicrosecondArray, Option<Tz>),
    Interval(Intervals),
    Uuid(FixedSizeBinaryArray),
    List {
        offsets: Vec<usize>,
        nulls: Option<NullBuffer>,
        element: u32,
        values: Box<ColumnEncoder>,
    },
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum TextKind {
    Text,
    Numeric,
    Json,
    Jsonb,
}

/// An interval as PostgreSQL holds it: months, days and microseconds, each apart.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct PgInterval {
    pub months: i32,
    pub days: i32,
    pub micros: i64,
}

impl From<IntervalMonthDayNano> for PgInterval {
    fn from(value: IntervalMonthDayNano) -> Self {
        Self {
            months: value.months,
            days: value.days,
            micros: value.nanoseconds / 1000,
        }
    }
}

/// A column of intervals or durations, each of whose values becomes a [`PgInterval`] without
/// passing through a narrower unit.
enum Intervals {
    MonthDayNano(IntervalMonthDayNanoArray),
    DayTime(IntervalDayTimeArray),
    YearMonth(IntervalYearMonthArray),
    Duration(ArrayRef, TimeUnit),
}

impl Intervals {
    fn try_new(array: &ArrayRef) -> Result<Self, PgError> {
        Ok(match array.data_type() {
            DataType::Interval(IntervalUnit::DayTime) => {
                Self::DayTime(array.as_primitive().clone())
            }
            DataType::Interval(IntervalUnit::YearMonth) => {
                Self::YearMonth(array.as_primitive().clone())
            }
            DataType::Duration(unit) => Self::Duration(Arc::clone(array), *unit),
            _ => Self::MonthDayNano(
                cast(array, &DataType::Interval(IntervalUnit::MonthDayNano))?
                    .as_primitive()
                    .clone(),
            ),
        })
    }

    fn is_null(&self, row: usize) -> bool {
        match self {
            Self::MonthDayNano(a) => a.is_null(row),
            Self::DayTime(a) => a.is_null(row),
            Self::YearMonth(a) => a.is_null(row),
            Self::Duration(a, _) => a.is_null(row),
        }
    }

    fn value(&self, row: usize) -> Result<PgInterval, PgError> {
        Ok(match self {
            Self::MonthDayNano(a) => a.value(row).into(),
            Self::DayTime(a) => {
                let v = a.value(row);
                PgInterval {
                    months: 0,
                    days: v.days,
                    micros: i64::from(v.milliseconds) * 1000,
                }
            }
            Self::YearMonth(a) => PgInterval {
                months: a.value(row),
                days: 0,
                micros: 0,
            },
            Self::Duration(a, unit) => {
                let micros = match unit {
                    TimeUnit::Second => a
                        .as_primitive::<DurationSecondType>()
                        .value(row)
                        .checked_mul(1_000_000),
                    TimeUnit::Millisecond => a
                        .as_primitive::<DurationMillisecondType>()
                        .value(row)
                        .checked_mul(1000),
                    TimeUnit::Microsecond => {
                        Some(a.as_primitive::<DurationMicrosecondType>().value(row))
                    }
                    TimeUnit::Nanosecond => {
                        Some(a.as_primitive::<DurationNanosecondType>().value(row) / 1000)
                    }
                }
                .ok_or_else(interval_out_of_range)?;
                PgInterval {
                    months: 0,
                    days: 0,
                    micros,
                }
            }
        })
    }
}

fn cast(array: &ArrayRef, to: &DataType) -> Result<ArrayRef, PgError> {
    if array.data_type() == to {
        return Ok(Arc::clone(array));
    }
    let options = CastOptions {
        safe: false,
        ..Default::default()
    };
    Ok(cast_with_options(array, to, &options)?)
}

impl ColumnEncoder {
    /// The encoder of `array`, a column of `field` that the client is told is of type `oid`,
    /// in the binary format if `binary`. It converts every value of `array`, so a caller that
    /// sends only some rows passes only those.
    pub fn try_new(
        field: &FieldRef,
        array: &ArrayRef,
        oid: u32,
        binary: bool,
        context: &EncodeContext,
    ) -> Result<Self, PgError> {
        let array = match array.data_type() {
            DataType::Dictionary(_, value) => cast(array, value)?,
            _ => Arc::clone(array),
        };
        let values = if array.data_type() == &DataType::Null {
            Values::Null
        } else {
            match oid {
                oid::BOOL => Values::Bool(cast(&array, &DataType::Boolean)?.as_boolean().clone()),
                oid::INT2 => Values::Int16(cast(&array, &DataType::Int16)?.as_primitive().clone()),
                oid::INT4 => Values::Int32(cast(&array, &DataType::Int32)?.as_primitive().clone()),
                oid::INT8 => Values::Int64(cast(&array, &DataType::Int64)?.as_primitive().clone()),
                oid::OID | oid::REGPROC | oid::REGCLASS | oid::REGTYPE => {
                    Values::Oid(cast(&array, &DataType::UInt32)?.as_primitive().clone())
                }
                oid::FLOAT4 => {
                    Values::Float32(cast(&array, &DataType::Float32)?.as_primitive().clone())
                }
                oid::FLOAT8 => {
                    Values::Float64(cast(&array, &DataType::Float64)?.as_primitive().clone())
                }
                oid::NUMERIC => Values::Text(formatted(&array)?, TextKind::Numeric),
                oid::BYTEA => {
                    Values::Bytes(cast(&array, &DataType::Binary)?.as_binary::<i32>().clone())
                }
                oid::DATE => Values::Date(cast(&array, &DataType::Date32)?.as_primitive().clone()),
                oid::TIME => Values::Time(
                    cast(&array, &DataType::Time64(TimeUnit::Microsecond))?
                        .as_primitive()
                        .clone(),
                ),
                oid::TIMESTAMP => Values::Timestamp(
                    cast(&array, &DataType::Timestamp(TimeUnit::Microsecond, None))?
                        .as_primitive()
                        .clone(),
                    None,
                ),
                oid::TIMESTAMPTZ => Values::Timestamp(
                    cast(
                        &array,
                        &DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                    )?
                    .as_primitive()
                    .clone(),
                    Some(context.time_zone),
                ),
                oid::INTERVAL => Values::Interval(Intervals::try_new(&array)?),
                oid::UUID => match array.data_type() {
                    DataType::FixedSizeBinary(16) => {
                        Values::Uuid(array.as_fixed_size_binary().clone())
                    }
                    _ => Values::Text(
                        cast(&array, &DataType::Utf8)?.as_string().clone(),
                        TextKind::Text,
                    ),
                },
                oid::JSON => Values::Text(json_strings(field, &array)?, TextKind::Json),
                oid::JSONB => Values::Text(json_strings(field, &array)?, TextKind::Jsonb),
                oid => match type_info(oid).map(|info| info.element) {
                    Some(element) if element != 0 => list_values(&array, element, binary, context)?,
                    _ => Values::Text(text_strings(&array)?, TextKind::Text),
                },
            }
        };
        Ok(Self { values, binary })
    }

    pub fn is_null(&self, row: usize) -> bool {
        match &self.values {
            Values::Null => true,
            Values::Bool(a) => a.is_null(row),
            Values::Int16(a) => a.is_null(row),
            Values::Int32(a) => a.is_null(row),
            Values::Int64(a) => a.is_null(row),
            Values::Oid(a) => a.is_null(row),
            Values::Float32(a) => a.is_null(row),
            Values::Float64(a) => a.is_null(row),
            Values::Text(a, _) => a.is_null(row),
            Values::Bytes(a) => a.is_null(row),
            Values::Date(a) => a.is_null(row),
            Values::Time(a) => a.is_null(row),
            Values::Timestamp(a, _) => a.is_null(row),
            Values::Interval(a) => a.is_null(row),
            Values::Uuid(a) => a.is_null(row),
            Values::List { nulls, .. } => nulls.as_ref().is_some_and(|n| n.is_null(row)),
        }
    }

    /// Writes the value of `row`, which is not null, to `out`. On an error `out` may hold part
    /// of the value; [`write_row`] takes it back.
    pub fn write(&self, row: usize, out: &mut BytesMut) -> Result<(), PgError> {
        if self.binary {
            self.write_binary(row, out)
        } else {
            self.write_text(row, out)
        }
    }

    fn write_text(&self, row: usize, out: &mut BytesMut) -> Result<(), PgError> {
        match &self.values {
            Values::Null => {}
            Values::Bool(a) => out.put_u8(if a.value(row) { b't' } else { b'f' }),
            Values::Int16(a) => put_display(out, a.value(row)),
            Values::Int32(a) => put_display(out, a.value(row)),
            Values::Int64(a) => put_display(out, a.value(row)),
            Values::Oid(a) => put_display(out, a.value(row)),
            Values::Float32(a) => {
                out.put_slice(format_float(f64::from(a.value(row)), true).as_bytes())
            }
            Values::Float64(a) => out.put_slice(format_float(a.value(row), false).as_bytes()),
            Values::Text(a, kind) => {
                let value = a.value(row);
                if *kind == TextKind::Text {
                    reject_nul(value)?;
                }
                out.put_slice(value.as_bytes())
            }
            Values::Bytes(a) => {
                out.put_slice(b"\\x");
                for b in a.value(row) {
                    let _ = write!(Hex(out), "{b:02x}");
                }
            }
            Values::Date(a) => out.put_slice(format_date(a.value(row))?.as_bytes()),
            Values::Time(a) => out.put_slice(format_time(checked_time(a.value(row))?).as_bytes()),
            Values::Timestamp(a, tz) => {
                out.put_slice(format_timestamp(a.value(row), tz.as_ref())?.as_bytes())
            }
            Values::Interval(a) => out.put_slice(format_interval(a.value(row)?).as_bytes()),
            Values::Uuid(a) => out.put_slice(
                uuid::Uuid::from_slice(a.value(row))
                    .map_err(PgError::internal)?
                    .hyphenated()
                    .to_string()
                    .as_bytes(),
            ),
            Values::List {
                offsets, values, ..
            } => {
                out.put_u8(b'{');
                for (i, element) in (offsets[row]..offsets[row + 1]).enumerate() {
                    if i > 0 {
                        out.put_u8(b',');
                    }
                    if values.is_null(element) {
                        out.put_slice(b"NULL");
                    } else {
                        let mut text = BytesMut::new();
                        values.write_text(element, &mut text)?;
                        put_array_element(out, &text);
                    }
                }
                out.put_u8(b'}');
            }
        }
        Ok(())
    }

    fn write_binary(&self, row: usize, out: &mut BytesMut) -> Result<(), PgError> {
        match &self.values {
            Values::Null => {}
            Values::Bool(a) => out.put_u8(u8::from(a.value(row))),
            Values::Int16(a) => out.put_i16(a.value(row)),
            Values::Int32(a) => out.put_i32(a.value(row)),
            Values::Int64(a) => out.put_i64(a.value(row)),
            Values::Oid(a) => out.put_u32(a.value(row)),
            Values::Float32(a) => out.put_f32(a.value(row)),
            Values::Float64(a) => out.put_f64(a.value(row)),
            Values::Text(a, kind) => match kind {
                TextKind::Text => out.put_slice(reject_nul(a.value(row))?.as_bytes()),
                TextKind::Json => out.put_slice(a.value(row).as_bytes()),
                TextKind::Jsonb => {
                    out.put_u8(1);
                    out.put_slice(a.value(row).as_bytes());
                }
                TextKind::Numeric => numeric_to_binary(a.value(row), out)?,
            },
            Values::Bytes(a) => out.put_slice(a.value(row)),
            Values::Date(a) => out.put_i32(pg_date(a.value(row))?),
            Values::Time(a) => out.put_i64(checked_time(a.value(row))?),
            Values::Timestamp(a, _) => out.put_i64(pg_timestamp(a.value(row))?),
            Values::Interval(a) => {
                let v = a.value(row)?;
                out.put_i64(v.micros);
                out.put_i32(v.days);
                out.put_i32(v.months);
            }
            Values::Uuid(a) => out.put_slice(a.value(row)),
            Values::List {
                offsets,
                element,
                values,
                ..
            } => {
                let (start, end) = (offsets[row], offsets[row + 1]);
                let has_null = (start..end).any(|i| values.is_null(i));
                if start == end {
                    // PostgreSQL's empty array has no dimensions.
                    out.put_i32(0);
                    out.put_i32(0);
                    out.put_u32(*element);
                    return Ok(());
                }
                out.put_i32(1);
                out.put_i32(i32::from(has_null));
                out.put_u32(*element);
                out.put_i32(i32::try_from(end - start).map_err(|_| value_too_large())?);
                out.put_i32(1);
                for i in start..end {
                    if values.is_null(i) {
                        out.put_i32(-1);
                    } else {
                        let at = out.len();
                        out.put_i32(0);
                        values.write_binary(i, out)?;
                        let len =
                            i32::try_from(out.len() - at - 4).map_err(|_| value_too_large())?;
                        out[at..at + 4].copy_from_slice(&len.to_be_bytes());
                    }
                }
            }
        }
        Ok(())
    }
}

fn value_too_large() -> PgError {
    PgError::new(PROGRAM_LIMIT_EXCEEDED, "a value is too large to send")
}

/// Writes the values of `row` of a batch's `encoders` as a `DataRow` holds them after its count
/// of columns: each as its length and bytes, or -1 if it is null. On an error, `out` is left as
/// it was, so that the caller can take back the row it began and send the error in its place;
/// the messages before it stay whole.
pub(crate) fn write_row(
    encoders: &[ColumnEncoder],
    row: usize,
    out: &mut BytesMut,
) -> Result<(), PgError> {
    let start = out.len();
    let result = encoders.iter().try_for_each(|encoder| {
        if encoder.is_null(row) {
            out.put_i32(-1);
            return Ok(());
        }
        let at = out.len();
        out.put_i32(0);
        encoder.write(row, out)?;
        let len = i32::try_from(out.len() - at - 4).map_err(|_| value_too_large())?;
        out[at..at + 4].copy_from_slice(&len.to_be_bytes());
        Ok(())
    });
    if result.is_err() {
        out.truncate(start);
    }
    result
}

/// Writes formatted text into a buffer.
struct Hex<'a>(&'a mut BytesMut);

impl std::fmt::Write for Hex<'_> {
    fn write_str(&mut self, s: &str) -> std::fmt::Result {
        self.0.put_slice(s.as_bytes());
        Ok(())
    }
}

fn put_display(out: &mut BytesMut, value: impl std::fmt::Display) {
    let _ = write!(Hex(out), "{value}");
}

/// Writes an element of an array's text, quoted as PostgreSQL quotes it when it must be.
fn put_array_element(out: &mut BytesMut, text: &[u8]) {
    let needs_quotes = text.is_empty()
        || text.eq_ignore_ascii_case(b"null")
        || text
            .iter()
            .any(|&b| matches!(b, b'{' | b'}' | b',' | b'"' | b'\\') || b.is_ascii_whitespace());
    if !needs_quotes {
        out.put_slice(text);
        return;
    }
    out.put_u8(b'"');
    for &b in text {
        if b == b'"' || b == b'\\' {
            out.put_u8(b'\\');
        }
        out.put_u8(b);
    }
    out.put_u8(b'"');
}

/// The values of a list column, whose elements are of type `element`. Only the elements the
/// list's rows hold are converted, however many more its values array has.
fn list_values(
    array: &ArrayRef,
    element: u32,
    binary: bool,
    context: &EncodeContext,
) -> Result<Values, PgError> {
    fn of<O: OffsetSizeTrait>(
        list: &GenericListArray<O>,
        element: u32,
        binary: bool,
        context: &EncodeContext,
        field: &FieldRef,
    ) -> Result<Values, PgError> {
        let offsets = list.value_offsets();
        let first = offsets.first().map_or(0, |o| o.as_usize());
        let last = offsets.last().map_or(0, |o| o.as_usize());
        let values = list.values().slice(first, last - first);
        Ok(Values::List {
            offsets: offsets.iter().map(|o| o.as_usize() - first).collect(),
            nulls: list.nulls().cloned(),
            element,
            values: Box::new(ColumnEncoder::try_new(
                field, &values, element, binary, context,
            )?),
        })
    }
    match array.data_type() {
        DataType::List(field) => of(array.as_list::<i32>(), element, binary, context, field),
        DataType::LargeList(field) => of(array.as_list::<i64>(), element, binary, context, field),
        DataType::FixedSizeList(field, _)
        | DataType::ListView(field)
        | DataType::LargeListView(field) => {
            let list = cast(array, &DataType::LargeList(Arc::clone(field)))?;
            of(list.as_list::<i64>(), element, binary, context, field)
        }
        other => Err(PgError::internal(format!("{other} is not a list"))),
    }
}

/// Each value of `array` as Arrow formats it.
fn formatted(array: &ArrayRef) -> Result<StringArray, PgError> {
    let options = FormatOptions::default();
    let formatter = ArrayFormatter::try_new(array.as_ref(), &options)?;
    let mut builder = StringBuilder::with_capacity(array.len(), array.len() * 8);
    for row in 0..array.len() {
        if array.is_null(row) {
            builder.append_null();
        } else {
            builder.append_value(formatter.value(row).to_string());
        }
    }
    Ok(builder.finish())
}

/// The values of a column sent as text: strings themselves, and others as Arrow formats them.
fn text_strings(array: &ArrayRef) -> Result<StringArray, PgError> {
    match array.data_type() {
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
            Ok(cast(array, &DataType::Utf8)?.as_string::<i32>().clone())
        }
        _ => formatted(array),
    }
}

/// A column written as JSON. Lists, structs and maps are walked here, with the fields their
/// types name, so that Lakeserve's variants are found wherever they are nested; Arrow's encoder
/// writes the other values.
enum JsonNode<'a> {
    Leaf(NullableEncoder<'a>),
    Variant(VariantArray),
    List {
        offsets: Vec<usize>,
        nulls: Option<NullBuffer>,
        values: Box<JsonNode<'a>>,
    },
    Struct {
        names: Vec<Vec<u8>>,
        nulls: Option<NullBuffer>,
        fields: Vec<JsonNode<'a>>,
    },
    /// A map, written as an object if its keys are strings, and otherwise as an array of
    /// `{"key": …, "value": …}` objects, which no two keys can collide in.
    Map {
        offsets: Vec<usize>,
        nulls: Option<NullBuffer>,
        keys: Box<JsonNode<'a>>,
        values: Box<JsonNode<'a>>,
        string_keys: bool,
    },
}

fn json_string(name: &str) -> Vec<u8> {
    serde_json::to_vec(name).unwrap_or_else(|_| b"\"\"".to_vec())
}

impl<'a> JsonNode<'a> {
    fn try_new(
        field: &'a FieldRef,
        array: &'a dyn Array,
        options: &'a EncoderOptions,
    ) -> Result<Self, PgError> {
        if is_variant_storage_field(field) {
            return Ok(Self::Variant(VariantArray::try_new(array)?));
        }
        Ok(match array.data_type() {
            DataType::List(child) => {
                let list = array.as_list::<i32>();
                Self::List {
                    offsets: list.value_offsets().iter().map(|o| o.as_usize()).collect(),
                    nulls: list.nulls().cloned(),
                    values: Box::new(Self::try_new(child, list.values().as_ref(), options)?),
                }
            }
            DataType::LargeList(child) => {
                let list = array.as_list::<i64>();
                Self::List {
                    offsets: list.value_offsets().iter().map(|o| o.as_usize()).collect(),
                    nulls: list.nulls().cloned(),
                    values: Box::new(Self::try_new(child, list.values().as_ref(), options)?),
                }
            }
            DataType::FixedSizeList(child, size) => {
                let list = array.as_fixed_size_list();
                let size = usize::try_from(*size).map_err(PgError::internal)?;
                Self::List {
                    offsets: (0..=list.len()).map(|i| i * size).collect(),
                    nulls: list.nulls().cloned(),
                    values: Box::new(Self::try_new(child, list.values().as_ref(), options)?),
                }
            }
            DataType::Struct(fields) => {
                let array = array.as_struct();
                Self::Struct {
                    names: fields.iter().map(|f| json_string(f.name())).collect(),
                    nulls: array.nulls().cloned(),
                    fields: fields
                        .iter()
                        .zip(array.columns())
                        .map(|(field, column)| Self::try_new(field, column.as_ref(), options))
                        .collect::<Result<_, _>>()?,
                }
            }
            DataType::Map(entries, _) => {
                let map = array.as_map();
                let DataType::Struct(entry_fields) = entries.data_type() else {
                    return Err(PgError::internal("a map's entries are not a struct"));
                };
                let (Some(key_field), Some(value_field)) =
                    (entry_fields.first(), entry_fields.get(1))
                else {
                    return Err(PgError::internal("a map's entries lack a key or a value"));
                };
                if map.keys().null_count() > 0 {
                    return Err(PgError::internal("a map has a null key"));
                }
                let string_keys = matches!(
                    key_field.data_type(),
                    DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
                );
                Self::Map {
                    offsets: map.value_offsets().iter().map(|o| o.as_usize()).collect(),
                    nulls: map.nulls().cloned(),
                    keys: Box::new(Self::try_new(key_field, map.keys().as_ref(), options)?),
                    values: Box::new(Self::try_new(value_field, map.values().as_ref(), options)?),
                    string_keys,
                }
            }
            _ => Self::Leaf(make_encoder(field, array, options)?),
        })
    }

    fn is_null(&self, idx: usize) -> bool {
        match self {
            Self::Leaf(encoder) => encoder.is_null(idx),
            Self::Variant(array) => array.is_null(idx),
            Self::List { nulls, .. } | Self::Struct { nulls, .. } | Self::Map { nulls, .. } => {
                nulls.as_ref().is_some_and(|n| n.is_null(idx))
            }
        }
    }

    /// Writes the value at `idx`, or `null`.
    fn encode(&mut self, idx: usize, out: &mut Vec<u8>) -> Result<(), PgError> {
        if self.is_null(idx) {
            out.extend_from_slice(b"null");
            return Ok(());
        }
        match self {
            Self::Leaf(encoder) => encoder.encode(idx, out),
            Self::Variant(array) => {
                use parquet_variant_json::VariantToJson;
                out.extend_from_slice(array.value(idx).to_json_string()?.as_bytes());
            }
            Self::List {
                offsets, values, ..
            } => {
                out.push(b'[');
                for (i, element) in (offsets[idx]..offsets[idx + 1]).enumerate() {
                    if i > 0 {
                        out.push(b',');
                    }
                    values.encode(element, out)?;
                }
                out.push(b']');
            }
            Self::Struct { names, fields, .. } => {
                out.push(b'{');
                for (i, (name, field)) in names.iter().zip(fields).enumerate() {
                    if i > 0 {
                        out.push(b',');
                    }
                    out.extend_from_slice(name);
                    out.push(b':');
                    field.encode(idx, out)?;
                }
                out.push(b'}');
            }
            Self::Map {
                offsets,
                keys,
                values,
                string_keys,
                ..
            } => {
                out.push(if *string_keys { b'{' } else { b'[' });
                for (i, entry) in (offsets[idx]..offsets[idx + 1]).enumerate() {
                    if i > 0 {
                        out.push(b',');
                    }
                    if *string_keys {
                        keys.encode(entry, out)?;
                        out.push(b':');
                        values.encode(entry, out)?;
                    } else {
                        out.extend_from_slice(b"{\"key\":");
                        keys.encode(entry, out)?;
                        out.extend_from_slice(b",\"value\":");
                        values.encode(entry, out)?;
                        out.push(b'}');
                    }
                }
                out.push(if *string_keys { b'}' } else { b']' });
            }
        }
        Ok(())
    }
}

/// Each value of `array`, a column of `field`, as JSON text.
fn json_strings(field: &FieldRef, array: &ArrayRef) -> Result<StringArray, PgError> {
    // A column of text typed `json`, as the catalog's `row_to_json` returns, holds JSON already.
    if array.data_type().is_string() {
        return Ok(cast(array, &DataType::Utf8)?.as_string().clone());
    }
    let options = EncoderOptions::default().with_explicit_nulls(true);
    let mut node = JsonNode::try_new(field, array.as_ref(), &options)?;
    let mut builder = StringBuilder::with_capacity(array.len(), array.len() * 16);
    let mut buf = Vec::new();
    for row in 0..array.len() {
        if array.is_null(row) {
            builder.append_null();
        } else {
            buf.clear();
            node.encode(row, &mut buf)?;
            builder.append_value(String::from_utf8_lossy(&buf));
        }
    }
    Ok(builder.finish())
}

/// A floating-point number as PostgreSQL writes it with `extra_float_digits` above 0: the
/// shortest text that reads back as the same number, in exponent form outside the usual range.
pub(crate) fn format_float(value: f64, single: bool) -> String {
    if value.is_nan() {
        return "NaN".into();
    }
    if value.is_infinite() {
        return if value > 0.0 { "Infinity" } else { "-Infinity" }.into();
    }
    if value == 0.0 {
        return if value.is_sign_negative() { "-0" } else { "0" }.into();
    }
    let scientific = if single {
        format!("{:e}", value as f32)
    } else {
        format!("{value:e}")
    };
    let (mantissa, exponent) = scientific.split_once('e').unwrap_or((&scientific, "0"));
    let exponent: i32 = exponent.parse().unwrap_or(0);
    let limit = if single { 6 } else { 15 };
    if (-4..limit).contains(&exponent) {
        if single {
            format!("{}", value as f32)
        } else {
            format!("{value}")
        }
    } else {
        format!(
            "{mantissa}e{}{:02}",
            if exponent < 0 { '-' } else { '+' },
            exponent.abs()
        )
    }
}

fn bc_year(year: i64) -> (i64, bool) {
    if year <= 0 {
        (1 - year, true)
    } else {
        (year, false)
    }
}

/// The proleptic Gregorian year, month and day of a day counted from 1970-01-01, for every day
/// a 64-bit count can hold.
fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let month = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    let year = yoe + era * 400 + i64::from(month <= 2);
    (year, month, day)
}

/// Fails unless `days` from 1970-01-01 is a day PostgreSQL's dates hold.
fn check_date(days: i64) -> Result<i64, PgError> {
    if (DATE_MIN_UNIX_DAYS..DATE_END_UNIX_DAYS).contains(&days) {
        Ok(days)
    } else {
        Err(date_out_of_range())
    }
}

/// A date of Arrow's, in days from 1970-01-01, as PostgreSQL's binary form counts it, from
/// 2000-01-01.
fn pg_date(days: i32) -> Result<i32, PgError> {
    let days = check_date(i64::from(days))? - i64::from(PG_EPOCH_DAYS);
    i32::try_from(days).map_err(|_| date_out_of_range())
}

/// A timestamp of Arrow's, in microseconds from 1970-01-01, as PostgreSQL's binary form counts
/// it, from 2000-01-01.
fn pg_timestamp(micros: i64) -> Result<i64, PgError> {
    if micros < TIMESTAMP_MIN_UNIX_MICROS {
        return Err(timestamp_out_of_range());
    }
    micros
        .checked_sub(PG_EPOCH_MICROS)
        .ok_or_else(timestamp_out_of_range)
}

/// Fails unless `micros` is a time of day, from 00:00:00 to 24:00:00 as PostgreSQL's hold.
fn checked_time(micros: i64) -> Result<i64, PgError> {
    if (0..=DAY_MICROS).contains(&micros) {
        Ok(micros)
    } else {
        Err(PgError::new(
            code::DATETIME_FIELD_OVERFLOW,
            "time out of range",
        ))
    }
}

fn format_date(days: i32) -> Result<String, PgError> {
    let (year, month, day) = civil_from_days(check_date(i64::from(days))?);
    let (year, bc) = bc_year(year);
    Ok(format!(
        "{year:04}-{month:02}-{day:02}{}",
        if bc { " BC" } else { "" }
    ))
}

fn fraction(micros: u32) -> String {
    if micros == 0 {
        String::new()
    } else {
        format!(".{micros:06}").trim_end_matches('0').to_string()
    }
}

fn format_time(micros: i64) -> String {
    let seconds = micros.div_euclid(1_000_000);
    let fraction_micros = micros.rem_euclid(1_000_000) as u32;
    format!(
        "{:02}:{:02}:{:02}{}",
        seconds / 3600,
        seconds / 60 % 60,
        seconds % 60,
        fraction(fraction_micros)
    )
}

/// The offset of `tz` from UTC at `micros` from 1970-01-01, in seconds. An instant beyond the
/// years chrono reckons takes the offset of the same moment of a 400-year cycle that it does,
/// which has the same calendar and so the same rules.
fn tz_offset(tz: &Tz, micros: i64) -> i32 {
    const CYCLE_SECONDS: i64 = 146_097 * 86_400;
    let seconds = micros.div_euclid(1_000_000);
    let seconds = if seconds > 400 * CYCLE_SECONDS {
        seconds.rem_euclid(CYCLE_SECONDS) + 5 * CYCLE_SECONDS
    } else if seconds < -400 * CYCLE_SECONDS {
        seconds.rem_euclid(CYCLE_SECONDS) - 5 * CYCLE_SECONDS
    } else {
        seconds
    };
    DateTime::from_timestamp(seconds, 0).map_or(0, |utc| {
        tz.offset_from_utc_datetime(&utc.naive_utc())
            .fix()
            .local_minus_utc()
    })
}

fn format_timestamp(micros: i64, tz: Option<&Tz>) -> Result<String, PgError> {
    if micros < TIMESTAMP_MIN_UNIX_MICROS {
        return Err(timestamp_out_of_range());
    }
    let offset = tz.map(|tz| tz_offset(tz, micros));
    let local = micros
        .checked_add(i64::from(offset.unwrap_or(0)) * 1_000_000)
        .ok_or_else(timestamp_out_of_range)?;
    let (year, month, day) = civil_from_days(local.div_euclid(DAY_MICROS));
    let (year, bc) = bc_year(year);
    let mut text = format!(
        "{year:04}-{month:02}-{day:02} {}",
        format_time(local.rem_euclid(DAY_MICROS))
    );
    if let Some(offset) = offset {
        let sign = if offset < 0 { '-' } else { '+' };
        let offset = offset.abs();
        let _ = write!(text, "{sign}{:02}", offset / 3600);
        if offset % 3600 != 0 {
            let _ = write!(text, ":{:02}", offset / 60 % 60);
        }
        if offset % 60 != 0 {
            let _ = write!(text, ":{:02}", offset % 60);
        }
    }
    if bc {
        text.push_str(" BC");
    }
    Ok(text)
}

/// An interval as PostgreSQL's default `IntervalStyle`, `postgres`, writes it.
pub(crate) fn format_interval(value: impl Into<PgInterval>) -> String {
    let value = value.into();
    let mut parts = Vec::new();
    let plural = |n: i64, unit: &str| {
        if n.abs() == 1 {
            format!("{n} {unit}")
        } else {
            format!("{n} {unit}s")
        }
    };
    let years = i64::from(value.months / 12);
    let months = i64::from(value.months % 12);
    if years != 0 {
        parts.push(plural(years, "year"));
    }
    if months != 0 {
        parts.push(plural(months, "mon"));
    }
    if value.days != 0 {
        parts.push(plural(i64::from(value.days), "day"));
    }
    let micros = value.micros;
    if micros != 0 || parts.is_empty() {
        let sign = if micros < 0 { "-" } else { "" };
        let micros = micros.unsigned_abs();
        let seconds = micros / 1_000_000;
        parts.push(format!(
            "{sign}{:02}:{:02}:{:02}{}",
            seconds / 3600,
            seconds / 60 % 60,
            seconds % 60,
            fraction((micros % 1_000_000) as u32)
        ));
    }
    parts.join(" ")
}

/// PostgreSQL's limits on a numeric: the digits before its point, and its display scale.
const NUMERIC_MAX_INTEGER_DIGITS: i64 = 131_072;
const NUMERIC_MAX_SCALE: i64 = 0x3fff;
/// The digits of Lakeserve's widest decimal type.
const DECIMAL_MAX_PRECISION: i64 = 38;

/// A numeric's value: a number, or one of PostgreSQL's special values.
#[derive(Debug, PartialEq)]
enum Numeric {
    NaN,
    Infinity { negative: bool },
    Finite(FiniteNumeric),
}

/// A finite numeric, kept as its significant digits and where its point falls, so that no
/// exponent is ever expanded into digits.
#[derive(Debug, PartialEq)]
struct FiniteNumeric {
    negative: bool,
    /// The digits from the first that is not zero to the last that is not; none for zero.
    digits: Vec<u8>,
    /// The value is 0.d₁d₂… × 10^point.
    point: i64,
    /// The digits written after the point.
    scale: i64,
}

fn numeric_overflow() -> PgError {
    PgError::new(
        code::NUMERIC_VALUE_OUT_OF_RANGE,
        "value overflows numeric format",
    )
}

impl FiniteNumeric {
    /// The number from `digits` (each 0 to 9) with `int_len` of them before the point, times
    /// 10^`exponent`, written with `scale` digits after the point.
    fn new(
        negative: bool,
        digits: &[u8],
        int_len: i64,
        exponent: i64,
        scale: i64,
    ) -> Result<Self, PgError> {
        if !(0..=NUMERIC_MAX_SCALE).contains(&scale) {
            return Err(numeric_overflow());
        }
        let (Some(first), Some(last)) = (
            digits.iter().position(|&d| d != 0),
            digits.iter().rposition(|&d| d != 0),
        ) else {
            return Ok(Self {
                negative: false,
                digits: Vec::new(),
                point: 0,
                scale,
            });
        };
        let point = int_len - first as i64 + exponent;
        if point > NUMERIC_MAX_INTEGER_DIGITS {
            return Err(numeric_overflow());
        }
        Ok(Self {
            negative,
            digits: digits[first..=last].to_vec(),
            point,
            scale,
        })
    }

    /// The digits needed to hold the number with its scale: those before the point, and the
    /// scale.
    fn precision(&self) -> i64 {
        let integer = if self.digits.is_empty() {
            0
        } else {
            self.point.max(0)
        };
        (integer + self.scale).max(1)
    }

    /// The digit at `power` of ten.
    fn digit(&self, power: i64) -> u8 {
        usize::try_from(self.point - 1 - power)
            .ok()
            .and_then(|i| self.digits.get(i))
            .copied()
            .unwrap_or(0)
    }

    /// The number written out in digits, as PostgreSQL writes it. Its length is that of its
    /// precision, which the caller bounds.
    fn plain(&self) -> String {
        let mut text = String::new();
        if self.negative {
            text.push('-');
        }
        let integer = if self.digits.is_empty() {
            0
        } else {
            self.point.max(0)
        };
        if integer == 0 {
            text.push('0');
        }
        for power in (0..integer).rev() {
            text.push(char::from(b'0' + self.digit(power)));
        }
        if self.scale > 0 {
            text.push('.');
            for power in 1..=self.scale {
                text.push(char::from(b'0' + self.digit(-power)));
            }
        }
        text
    }

    /// Writes the number in PostgreSQL's binary form: base-10000 digits with a weight, a sign
    /// and a display scale.
    fn write_binary(&self, out: &mut BytesMut) -> Result<(), PgError> {
        let scale = u16::try_from(self.scale).map_err(|_| numeric_overflow())?;
        if self.digits.is_empty() {
            out.put_i16(0);
            out.put_i16(0);
            out.put_u16(0);
            out.put_u16(scale);
            return Ok(());
        }
        // The digit at power p of ten falls in the group of weight floor(p / 4).
        let weight = (self.point - 1).div_euclid(4);
        let last = (self.point - self.digits.len() as i64).div_euclid(4);
        let count = usize::try_from(weight - last + 1).map_err(|_| numeric_overflow())?;
        let mut groups = vec![0i16; count];
        for (i, &d) in self.digits.iter().enumerate() {
            let power = self.point - 1 - i as i64;
            let group = (weight - power.div_euclid(4)) as usize;
            groups[group] += i16::from(d) * 10i16.pow(power.rem_euclid(4) as u32);
        }
        out.put_i16(i16::try_from(count).map_err(|_| numeric_overflow())?);
        out.put_i16(i16::try_from(weight).map_err(|_| numeric_overflow())?);
        out.put_u16(if self.negative { 0x4000 } else { 0 });
        out.put_u16(scale);
        for group in groups {
            out.put_i16(group);
        }
        Ok(())
    }
}

/// An exponent of a numeric's text, which PostgreSQL bounds by half of a 32-bit integer.
fn parse_exponent(text: &str) -> Option<Result<i64, PgError>> {
    let (negative, digits) = match text.as_bytes().first()? {
        b'-' => (true, &text[1..]),
        b'+' => (false, &text[1..]),
        _ => (false, text),
    };
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let mut value: i64 = 0;
    for b in digits.bytes() {
        value = value * 10 + i64::from(b - b'0');
        if value >= i64::from(i32::MAX / 2) {
            return Some(Err(numeric_overflow()));
        }
    }
    Some(Ok(if negative { -value } else { value }))
}

/// A numeric's text: digits with a point, a sign and an exponent, or one of `NaN`, `Infinity`
/// and `-Infinity`.
fn parse_numeric(text: &str) -> Result<Numeric, PgError> {
    let invalid = || invalid_input("numeric", text);
    let trimmed = text.trim();
    if trimmed.eq_ignore_ascii_case("nan") {
        return Ok(Numeric::NaN);
    }
    let (negative, unsigned) = match trimmed.as_bytes().first() {
        Some(b'-') => (true, &trimmed[1..]),
        Some(b'+') => (false, &trimmed[1..]),
        _ => (false, trimmed),
    };
    if unsigned.eq_ignore_ascii_case("infinity") || unsigned.eq_ignore_ascii_case("inf") {
        return Ok(Numeric::Infinity { negative });
    }
    let (mantissa, exponent) = match unsigned.find(['e', 'E']) {
        Some(i) => (
            &unsigned[..i],
            parse_exponent(&unsigned[i + 1..]).ok_or_else(invalid)??,
        ),
        None => (unsigned, 0),
    };
    let (int_part, frac_part) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    if (int_part.is_empty() && frac_part.is_empty())
        || !int_part.bytes().all(|b| b.is_ascii_digit())
        || !frac_part.bytes().all(|b| b.is_ascii_digit())
    {
        return Err(invalid());
    }
    let digits: Vec<u8> = int_part
        .bytes()
        .chain(frac_part.bytes())
        .map(|b| b - b'0')
        .collect();
    let scale = (frac_part.len() as i64 - exponent).max(0);
    Ok(Numeric::Finite(FiniteNumeric::new(
        negative,
        &digits,
        int_part.len() as i64,
        exponent,
        scale,
    )?))
}

/// Writes the numeric of text `text` in PostgreSQL's binary form.
pub(crate) fn numeric_to_binary(text: &str, out: &mut BytesMut) -> Result<(), PgError> {
    let special = |out: &mut BytesMut, sign: u16| {
        out.put_i16(0);
        out.put_i16(0);
        out.put_u16(sign);
        out.put_u16(0);
    };
    match parse_numeric(text)? {
        Numeric::NaN => special(out, 0xC000),
        Numeric::Infinity { negative: false } => special(out, 0xD000),
        Numeric::Infinity { negative: true } => special(out, 0xF000),
        Numeric::Finite(number) => number.write_binary(out)?,
    }
    Ok(())
}

/// A numeric in PostgreSQL's binary form, which it checks as PostgreSQL's `numeric_recv` does:
/// its length, sign, scale and digits. Digits that its scale hides are dropped.
fn decode_numeric_binary(bytes: &[u8]) -> Result<Numeric, PgError> {
    let invalid = || invalid_binary("numeric");
    if bytes.len() < 8 {
        return Err(invalid());
    }
    let read = |i: usize| i16::from_be_bytes([bytes[i], bytes[i + 1]]);
    let count = usize::try_from(read(0)).map_err(|_| invalid())?;
    let weight = i64::from(read(2));
    let sign = read(4) as u16;
    let scale = read(6) as u16;
    if bytes.len() != 8 + 2 * count || scale > NUMERIC_MAX_SCALE as u16 {
        return Err(invalid());
    }
    let mut digits = Vec::with_capacity(4 * count);
    for i in 0..count {
        let group = read(8 + 2 * i);
        if !(0..10_000).contains(&group) {
            return Err(invalid());
        }
        digits
            .extend([group / 1000, group / 100 % 10, group / 10 % 10, group % 10].map(|d| d as u8));
    }
    let negative = match sign {
        0x0000 => false,
        0x4000 => true,
        0xC000 => return Ok(Numeric::NaN),
        0xD000 => return Ok(Numeric::Infinity { negative: false }),
        0xF000 => return Ok(Numeric::Infinity { negative: true }),
        _ => return Err(invalid()),
    };
    // The first group's first digit is at power 4 × weight + 3 of ten.
    let int_len = 4 * (weight + 1);
    let shown = usize::try_from((int_len + i64::from(scale)).clamp(0, digits.len() as i64))
        .unwrap_or_default();
    digits.truncate(shown);
    Ok(Numeric::Finite(FiniteNumeric::new(
        negative,
        &digits,
        int_len,
        0,
        i64::from(scale),
    )?))
}

/// The text of a numeric in PostgreSQL's binary form.
#[cfg(test)]
fn numeric_from_binary(bytes: &[u8]) -> Result<String, PgError> {
    Ok(match decode_numeric_binary(bytes)? {
        Numeric::NaN => "NaN".into(),
        Numeric::Infinity { negative } => if negative { "-Infinity" } else { "Infinity" }.into(),
        Numeric::Finite(number) => number.plain(),
    })
}

/// A numeric parameter, which must fit Lakeserve's decimals: they hold neither PostgreSQL's
/// special values nor more than 38 digits, and a value is never rounded or changed to fit.
fn numeric_param(numeric: Numeric) -> Result<Value, PgError> {
    match numeric {
        Numeric::NaN | Numeric::Infinity { .. } => Err(PgError::unsupported(
            "NaN and infinite numeric parameters are not supported: Lakeserve's decimals cannot hold them",
        )),
        Numeric::Finite(number) => {
            let precision = number.precision();
            if precision > DECIMAL_MAX_PRECISION {
                return Err(PgError::new(
                    code::NUMERIC_VALUE_OUT_OF_RANGE,
                    format!(
                        "a numeric parameter needs {precision} digits, but Lakeserve's decimals hold at most {DECIMAL_MAX_PRECISION}"
                    ),
                ));
            }
            Ok(Value::Numeric(number.plain()))
        }
    }
}

/// A parameter's value, decoded from what the client bound.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Value {
    Null,
    Bool(bool),
    Int(i64, u32),
    Float(f64, u32),
    /// A number written out in digits, which fits a decimal of at most 38 of them.
    Numeric(String),
    Text(String),
    Bytes(Vec<u8>),
    Date(NaiveDate),
    Time(NaiveTime),
    Timestamp(NaiveDateTime),
    Timestamptz(DateTime<Utc>),
    Interval {
        months: i32,
        days: i32,
        micros: i64,
    },
    Array(Vec<Value>, u32),
}

impl From<PgInterval> for Value {
    fn from(value: PgInterval) -> Self {
        Value::Interval {
            months: value.months,
            days: value.days,
            micros: value.micros,
        }
    }
}

fn invalid_input(type_name: &str, text: &str) -> PgError {
    PgError::new(
        code::INVALID_TEXT_REPRESENTATION,
        format!("invalid input syntax for type {type_name}: \"{text}\""),
    )
}

fn invalid_datetime(type_name: &str, text: &str) -> PgError {
    PgError::new(
        code::INVALID_DATETIME_FORMAT,
        format!("invalid input syntax for type {type_name}: \"{text}\""),
    )
}

fn invalid_binary(type_name: &str) -> PgError {
    PgError::new(
        code::INVALID_PARAMETER_VALUE,
        format!("incorrect binary data format in a parameter of type {type_name}"),
    )
}

fn infinite(type_name: &str) -> PgError {
    PgError::unsupported(format!(
        "infinite {type_name} values are not supported: Lakeserve's cannot hold them"
    ))
}

fn be<const N: usize>(bytes: &[u8], type_name: &str) -> Result<[u8; N], PgError> {
    bytes.try_into().map_err(|_| invalid_binary(type_name))
}

fn type_name(oid: u32) -> &'static str {
    type_info(oid).map_or("unknown", |t| t.name)
}

/// The types of the parameters that are decoded: each to a value of its own type, in both
/// formats. Any other type is refused rather than taken as text.
fn scalar_param_supported(oid: u32) -> bool {
    matches!(
        oid,
        oid::BOOL
            | oid::BYTEA
            | oid::CHAR
            | oid::NAME
            | oid::INT8
            | oid::INT2
            | oid::INT4
            | oid::REGPROC
            | oid::TEXT
            | oid::OID
            | oid::JSON
            | oid::FLOAT4
            | oid::FLOAT8
            | oid::UNKNOWN
            | oid::BPCHAR
            | oid::VARCHAR
            | oid::DATE
            | oid::TIME
            | oid::TIMESTAMP
            | oid::TIMESTAMPTZ
            | oid::INTERVAL
            | oid::NUMERIC
            | oid::REGCLASS
            | oid::REGTYPE
            | oid::UUID
            | oid::JSONB
    )
}

fn param_supported(oid: u32) -> bool {
    scalar_param_supported(oid)
        || type_info(oid).is_some_and(|t| t.element != 0 && scalar_param_supported(t.element))
}

/// The text of a parameter or of a text value in the binary format: UTF-8 without a NUL.
fn param_text(bytes: &[u8]) -> Result<&str, PgError> {
    let text = std::str::from_utf8(bytes).map_err(|_| {
        PgError::new(
            CHARACTER_NOT_IN_REPERTOIRE,
            "invalid byte sequence for encoding \"UTF8\" in a parameter",
        )
    })?;
    reject_nul(text)
}

/// The value of a parameter of type `oid`, given in the binary format if `binary`. Text
/// without an offset is of the session's `time_zone`.
pub(crate) fn decode_param(
    oid: u32,
    binary: bool,
    bytes: &[u8],
    time_zone: &Tz,
) -> Result<Value, PgError> {
    if !param_supported(oid) {
        return Err(PgError::unsupported(format!(
            "parameters of type {} (OID {oid}) are not supported",
            type_name(oid)
        )));
    }
    if binary {
        decode_binary(oid, bytes)
    } else {
        decode_text(oid, param_text(bytes)?, time_zone)
    }
}

fn json_value(text: &str, type_name: &str) -> Result<Value, PgError> {
    serde_json::from_str::<serde_json::Value>(text).map_err(|_| invalid_input(type_name, text))?;
    Ok(Value::Text(text.to_string()))
}

fn decode_binary(oid: u32, bytes: &[u8]) -> Result<Value, PgError> {
    let name = type_name(oid);
    Ok(match oid {
        oid::BOOL => Value::Bool(be::<1>(bytes, name)?[0] != 0),
        oid::INT2 => Value::Int(i64::from(i16::from_be_bytes(be(bytes, name)?)), oid),
        oid::INT4 => Value::Int(i64::from(i32::from_be_bytes(be(bytes, name)?)), oid),
        oid::OID | oid::REGPROC | oid::REGCLASS | oid::REGTYPE => {
            Value::Int(i64::from(u32::from_be_bytes(be(bytes, name)?)), oid::INT8)
        }
        oid::INT8 => Value::Int(i64::from_be_bytes(be(bytes, name)?), oid),
        oid::FLOAT4 => Value::Float(f64::from(f32::from_be_bytes(be(bytes, name)?)), oid),
        oid::FLOAT8 => Value::Float(f64::from_be_bytes(be(bytes, name)?), oid),
        oid::NUMERIC => numeric_param(decode_numeric_binary(bytes)?)?,
        oid::BYTEA => Value::Bytes(bytes.to_vec()),
        oid::DATE => Value::Date(date_from_pg_days(i32::from_be_bytes(be(bytes, name)?))?),
        oid::TIME => Value::Time(time_from_micros(i64::from_be_bytes(be(bytes, name)?))?),
        oid::TIMESTAMP | oid::TIMESTAMPTZ => {
            let utc = timestamp_from_pg_micros(i64::from_be_bytes(be(bytes, name)?), name)?;
            if oid == oid::TIMESTAMP {
                Value::Timestamp(utc.naive_utc())
            } else {
                Value::Timestamptz(utc)
            }
        }
        oid::INTERVAL => {
            let b: [u8; 16] = be(bytes, name)?;
            interval_value(
                i32::from_be_bytes([b[12], b[13], b[14], b[15]]),
                i32::from_be_bytes([b[8], b[9], b[10], b[11]]),
                i64::from_be_bytes([b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7]]),
            )?
        }
        oid::UUID => Value::Text(
            uuid::Uuid::from_slice(bytes)
                .map_err(|_| invalid_binary(name))?
                .hyphenated()
                .to_string(),
        ),
        oid::JSON => json_value(param_text(bytes)?, name)?,
        oid::JSONB => match bytes.split_first() {
            Some((1, body)) => json_value(param_text(body)?, name)?,
            Some((version, _)) => {
                return Err(PgError::new(
                    code::INVALID_PARAMETER_VALUE,
                    format!("unsupported jsonb version number {version}"),
                ));
            }
            None => return Err(invalid_binary(name)),
        },
        oid::TEXT | oid::VARCHAR | oid::BPCHAR | oid::NAME | oid::UNKNOWN | oid::CHAR => {
            Value::Text(param_text(bytes)?.to_string())
        }
        oid => match type_info(oid) {
            Some(info) if info.element != 0 => decode_binary_array(info.element, bytes)?,
            _ => {
                return Err(PgError::unsupported(format!(
                    "parameters of type {name} (OID {oid}) are not supported"
                )));
            }
        },
    })
}

/// A one-dimensional array of elements of type `element` in PostgreSQL's binary form, whose
/// header is checked whole before anything is reserved for its elements.
fn decode_binary_array(element: u32, bytes: &[u8]) -> Result<Value, PgError> {
    let invalid = || invalid_binary("array");
    let read = |at: usize| -> Result<i32, PgError> {
        bytes
            .get(at..at + 4)
            .map(|b| i32::from_be_bytes([b[0], b[1], b[2], b[3]]))
            .ok_or_else(invalid)
    };
    let dimensions = read(0)?;
    let flags = read(4)?;
    let element_type = read(8)? as u32;
    if flags != 0 && flags != 1 {
        return Err(invalid());
    }
    if element_type != element {
        return Err(PgError::new(
            code::DATATYPE_MISMATCH,
            format!(
                "binary data has array element type {element_type} ({}) instead of expected {element} ({})",
                type_name(element_type),
                type_name(element)
            ),
        ));
    }
    match dimensions {
        0 if bytes.len() == 12 => return Ok(Value::Array(vec![], element)),
        1 => {}
        2..=6 => {
            return Err(PgError::unsupported(
                "array parameters of more than one dimension are not supported",
            ));
        }
        _ => return Err(invalid()),
    }
    let count = usize::try_from(read(12)?).map_err(|_| invalid())?;
    let lower_bound = read(16)?;
    if count > 0 && lower_bound != 1 {
        return Err(PgError::unsupported(
            "array parameters whose lower bound is not 1 are not supported",
        ));
    }
    // Every element has at least its length.
    if count > (bytes.len() - 20) / 4 {
        return Err(invalid());
    }
    if count > MAX_ARRAY_PARAM_ELEMENTS {
        return Err(too_many_elements());
    }
    let mut at = 20;
    let mut values = Vec::with_capacity(count);
    for _ in 0..count {
        let len = read(at)?;
        at += 4;
        if len == -1 {
            values.push(Value::Null);
            continue;
        }
        let end = usize::try_from(len)
            .ok()
            .and_then(|len| at.checked_add(len))
            .filter(|end| *end <= bytes.len())
            .ok_or_else(invalid)?;
        values.push(decode_binary(element, &bytes[at..end])?);
        at = end;
    }
    if at != bytes.len() {
        return Err(invalid());
    }
    Ok(Value::Array(values, element))
}

fn date_from_unix_days(days: i64) -> Result<NaiveDate, PgError> {
    i32::try_from(check_date(days)? + 719_163)
        .ok()
        .and_then(NaiveDate::from_num_days_from_ce_opt)
        .ok_or_else(date_out_of_range)
}

/// A date in PostgreSQL's binary form, days from 2000-01-01.
fn date_from_pg_days(days: i32) -> Result<NaiveDate, PgError> {
    if days == i32::MIN || days == i32::MAX {
        return Err(infinite("date"));
    }
    date_from_unix_days(i64::from(days) + i64::from(PG_EPOCH_DAYS))
}

/// A timestamp in PostgreSQL's binary form, microseconds from 2000-01-01.
fn timestamp_from_pg_micros(micros: i64, type_name: &str) -> Result<DateTime<Utc>, PgError> {
    if micros == i64::MIN || micros == i64::MAX {
        return Err(infinite(type_name));
    }
    micros
        .checked_add(PG_EPOCH_MICROS)
        .filter(|unix| *unix >= TIMESTAMP_MIN_UNIX_MICROS)
        .and_then(DateTime::from_timestamp_micros)
        .ok_or_else(timestamp_out_of_range)
}

/// A time of day from microseconds after midnight. PostgreSQL's 24:00:00 is refused in both
/// formats, as Lakeserve's times end before it.
fn time_from_micros(micros: i64) -> Result<NaiveTime, PgError> {
    if micros == DAY_MICROS {
        return Err(PgError::unsupported(
            "the time 24:00:00 is not supported: Lakeserve's times end at 23:59:59.999999",
        ));
    }
    if !(0..DAY_MICROS).contains(&micros) {
        return Err(PgError::new(
            code::DATETIME_FIELD_OVERFLOW,
            "time out of range",
        ));
    }
    NaiveTime::from_num_seconds_from_midnight_opt(
        (micros / 1_000_000) as u32,
        ((micros % 1_000_000) * 1000) as u32,
    )
    .ok_or_else(|| invalid_binary("time"))
}

/// The value of a parameter of type `oid` given as text; text of a time without an offset is
/// of `time_zone`.
pub(crate) fn decode_text(oid: u32, text: &str, time_zone: &Tz) -> Result<Value, PgError> {
    let name = type_name(oid);
    let trimmed = text.trim();
    Ok(match oid {
        oid::BOOL => match trimmed.to_ascii_lowercase().as_str() {
            "t" | "true" | "y" | "yes" | "on" | "1" => Value::Bool(true),
            "f" | "false" | "n" | "no" | "off" | "0" => Value::Bool(false),
            _ => return Err(invalid_input("boolean", text)),
        },
        oid::INT2 | oid::INT4 | oid::INT8 | oid::OID => {
            let value: i64 = trimmed.parse().map_err(|_| invalid_input(name, text))?;
            let (min, max) = match oid {
                oid::INT2 => (i64::from(i16::MIN), i64::from(i16::MAX)),
                oid::INT4 => (i64::from(i32::MIN), i64::from(i32::MAX)),
                oid::OID => (0, i64::from(u32::MAX)),
                _ => (i64::MIN, i64::MAX),
            };
            if !(min..=max).contains(&value) {
                return Err(PgError::new(
                    code::NUMERIC_VALUE_OUT_OF_RANGE,
                    format!("value \"{text}\" is out of range for type {name}"),
                ));
            }
            Value::Int(value, if oid == oid::OID { oid::INT8 } else { oid })
        }
        // An object's OID, as the binary form gives it, or its name, which the catalog resolves.
        oid::REGPROC | oid::REGCLASS | oid::REGTYPE => match trimmed.parse::<u32>() {
            Ok(value) => Value::Int(i64::from(value), oid::INT8),
            Err(_) => Value::Text(text.to_string()),
        },
        oid::FLOAT4 | oid::FLOAT8 => {
            let value = match trimmed.to_ascii_lowercase().as_str() {
                "nan" => f64::NAN,
                "infinity" | "inf" | "+infinity" => f64::INFINITY,
                "-infinity" | "-inf" => f64::NEG_INFINITY,
                _ => trimmed.parse().map_err(|_| invalid_input(name, text))?,
            };
            Value::Float(value, oid)
        }
        oid::NUMERIC => numeric_param(parse_numeric(trimmed)?)?,
        oid::BYTEA => Value::Bytes(decode_bytea_text(text)?),
        oid::DATE => Value::Date(parse_datetime(trimmed, "date")?.local.date()),
        oid::TIME => Value::Time(parse_time(trimmed)?),
        oid::TIMESTAMP => Value::Timestamp(parse_datetime(trimmed, "timestamp")?.local),
        oid::TIMESTAMPTZ => Value::Timestamptz(
            parse_datetime(trimmed, "timestamp with time zone")?.instant(time_zone)?,
        ),
        oid::INTERVAL => {
            let interval = parse_interval(text)?;
            interval_value(interval.months, interval.days, interval.micros)?
        }
        oid::UUID => Value::Text(
            uuid::Uuid::parse_str(trimmed)
                .map_err(|_| invalid_input("uuid", text))?
                .hyphenated()
                .to_string(),
        ),
        oid::JSON | oid::JSONB => json_value(text, name)?,
        oid::TEXT | oid::VARCHAR | oid::BPCHAR | oid::NAME | oid::UNKNOWN | oid::CHAR => {
            Value::Text(text.to_string())
        }
        oid => match type_info(oid) {
            Some(info) if info.element != 0 => Value::Array(
                parse_array_text(text)?
                    .into_iter()
                    .map(|element| match element {
                        None => Ok(Value::Null),
                        Some(element) => decode_text(info.element, &element, time_zone),
                    })
                    .collect::<Result<_, _>>()?,
                info.element,
            ),
            _ => {
                return Err(PgError::unsupported(format!(
                    "parameters of type {name} (OID {oid}) are not supported"
                )));
            }
        },
    })
}

fn decode_bytea_text(text: &str) -> Result<Vec<u8>, PgError> {
    let invalid = || invalid_input("bytea", text);
    let nibble = |b: u8| (b as char).to_digit(16).map(|d| d as u8);
    if let Some(hex) = text.strip_prefix("\\x") {
        // Whitespace may come between bytes, never between a byte's two digits.
        let hex = hex.as_bytes();
        let mut out = Vec::with_capacity(hex.len() / 2);
        let mut i = 0;
        while i < hex.len() {
            if hex[i].is_ascii_whitespace() {
                i += 1;
                continue;
            }
            let high = nibble(hex[i]).ok_or_else(invalid)?;
            let low = hex
                .get(i + 1)
                .and_then(|&b| nibble(b))
                .ok_or_else(invalid)?;
            out.push(high << 4 | low);
            i += 2;
        }
        return Ok(out);
    }
    // The escape form: `\\` and `\ooo`, from `\000` to `\377`.
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'\\' {
            if bytes.get(i + 1) == Some(&b'\\') {
                out.push(b'\\');
                i += 2;
            } else {
                let octal = match bytes.get(i + 1..i + 4) {
                    Some(&[a @ b'0'..=b'3', b @ b'0'..=b'7', c @ b'0'..=b'7']) => {
                        (a - b'0') << 6 | (b - b'0') << 3 | (c - b'0')
                    }
                    _ => return Err(invalid()),
                };
                out.push(octal);
                i += 4;
            }
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    Ok(out)
}

/// A zone that a date and time's text names.
#[derive(Debug)]
enum Zone {
    /// Seconds east of UTC.
    Offset(i32),
    Named(Tz),
}

/// A date and time as a parameter's text gives them, `2026-07-01 12:00:00.5+02`,
/// `0001-12-31 BC` and the like.
#[derive(Debug)]
struct DateTimeText {
    local: NaiveDateTime,
    zone: Option<Zone>,
}

impl DateTimeText {
    /// The instant it names: at its zone, or else in `session` as PostgreSQL reads a local
    /// time.
    fn instant(&self, session: &Tz) -> Result<DateTime<Utc>, PgError> {
        match &self.zone {
            Some(Zone::Offset(seconds)) => self
                .local
                .checked_sub_signed(TimeDelta::seconds(i64::from(*seconds)))
                .map(|t| t.and_utc()),
            Some(Zone::Named(tz)) => resolve_local(tz, self.local),
            None => resolve_local(session, self.local),
        }
        .ok_or_else(timestamp_out_of_range)
    }
}

/// The instant of the local time `local` in `tz`, by PostgreSQL's rules where clocks change: a
/// time that a change skips over is read with the offset before the change, and a time that
/// occurs twice with the offset after it.
fn resolve_local(tz: &Tz, local: NaiveDateTime) -> Option<DateTime<Utc>> {
    match tz.from_local_datetime(&local) {
        MappedLocalTime::Single(t) => Some(t.to_utc()),
        MappedLocalTime::Ambiguous(_, later) => Some(later.to_utc()),
        MappedLocalTime::None => {
            let before = (1..=48).find_map(|hours| {
                tz.from_local_datetime(&local.checked_sub_signed(TimeDelta::hours(hours))?)
                    .latest()
            })?;
            let offset = before.offset().fix().local_minus_utc();
            local
                .checked_sub_signed(TimeDelta::seconds(i64::from(offset)))
                .map(|t| t.and_utc())
        }
    }
}

fn strip_suffix_ignore_case<'a>(text: &'a str, suffix: &str) -> Option<&'a str> {
    let at = text.len().checked_sub(suffix.len())?;
    (text.is_char_boundary(at) && text[at..].eq_ignore_ascii_case(suffix)).then(|| &text[..at])
}

/// Splits a run of between `min` and `max` ASCII digits off the front of `text`.
fn take_digits(text: &str, min: usize, max: usize) -> Option<(&str, &str)> {
    let len = text.bytes().take_while(u8::is_ascii_digit).count();
    (min..=max).contains(&len).then(|| text.split_at(len))
}

/// A date, `Y-MM-DD`, at the front of `text`, and what follows it.
fn take_date(text: &str) -> Option<(i32, u32, u32, &str)> {
    let (year, rest) = take_digits(text, 1, 9)?;
    let (month, rest) = take_digits(rest.strip_prefix('-')?, 1, 2)?;
    let (day, rest) = take_digits(rest.strip_prefix('-')?, 1, 2)?;
    Some((
        year.parse().ok()?,
        month.parse().ok()?,
        day.parse().ok()?,
        rest,
    ))
}

/// A time of day, `HH:MM[:SS[.ffffff]]`, at the front of `text`, as microseconds after
/// midnight rounded to the microsecond, and what follows it. 24:00:00 is the end of the day.
fn take_clock(text: &str) -> Option<(i64, &str)> {
    let (hours, rest) = take_digits(text, 1, 2)?;
    let (minutes, mut rest) = take_digits(rest.strip_prefix(':')?, 2, 2)?;
    let mut seconds = "0";
    let mut micros = 0i64;
    if let Some(after) = rest.strip_prefix(':') {
        (seconds, rest) = take_digits(after, 2, 2)?;
        if let Some(after) = rest.strip_prefix('.') {
            let (digits, after) = take_digits(after, 1, usize::MAX)?;
            rest = after;
            for (i, d) in digits.bytes().take(6).enumerate() {
                micros += i64::from(d - b'0') * 10i64.pow(5 - i as u32);
            }
            if digits.as_bytes().get(6).is_some_and(|d| *d >= b'5') {
                micros += 1;
            }
        }
    }
    let (hours, minutes, seconds): (i64, i64, i64) = (
        hours.parse().ok()?,
        minutes.parse().ok()?,
        seconds.parse().ok()?,
    );
    if hours > 24 || minutes > 59 || seconds > 60 {
        return None;
    }
    let total = hours * HOUR_MICROS + minutes * MINUTE_MICROS + seconds * 1_000_000 + micros;
    (hours < 24 || total == DAY_MICROS).then_some((total, rest))
}

/// A zone after a date and time: none, `Z`, `UTC`, an offset such as `+05`, `-0330` or
/// `+05:30`, or a name of the IANA database.
fn parse_zone(text: &str) -> Option<Option<Zone>> {
    if text.is_empty() {
        return Some(None);
    }
    if ["z", "utc", "gmt", "zulu"]
        .iter()
        .any(|name| text.eq_ignore_ascii_case(name))
    {
        return Some(Some(Zone::Offset(0)));
    }
    if let Some(sign) = text.chars().next().filter(|c| matches!(c, '+' | '-')) {
        let digits: String = text[1..].chars().filter(|c| *c != ':').collect();
        if digits.is_empty() || digits.len() > 6 || !digits.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        let digits = if digits.len() % 2 == 1 {
            format!("0{digits}")
        } else {
            digits
        };
        let field =
            |i: usize| -> Option<i32> { digits.get(i..i + 2).map_or(Some(0), |f| f.parse().ok()) };
        let (hours, minutes, seconds) = (field(0)?, field(2)?, field(4)?);
        if hours > 15 || minutes > 59 || seconds > 59 {
            return None;
        }
        let offset = hours * 3600 + minutes * 60 + seconds;
        return Some(Some(Zone::Offset(if sign == '-' {
            -offset
        } else {
            offset
        })));
    }
    let tz = text.parse::<Tz>().ok().or_else(|| {
        chrono_tz::TZ_VARIANTS
            .iter()
            .find(|tz| tz.name().eq_ignore_ascii_case(text))
            .copied()
    })?;
    Some(Some(Zone::Named(tz)))
}

/// The text of a `date`, `timestamp` or `timestamptz` parameter. Years before 1 are written
/// with ` BC`, as PostgreSQL writes them; its infinities are refused, as Lakeserve's types do
/// not hold them.
fn parse_datetime(text: &str, type_name: &str) -> Result<DateTimeText, PgError> {
    let invalid = || invalid_datetime(type_name, text);
    let lower = text.to_ascii_lowercase();
    match lower.as_str() {
        "infinity" | "+infinity" | "-infinity" => return Err(infinite(type_name)),
        "epoch" => {
            return Ok(DateTimeText {
                local: DateTime::UNIX_EPOCH.naive_utc(),
                zone: Some(Zone::Offset(0)),
            });
        }
        "now" | "today" | "tomorrow" | "yesterday" => {
            return Err(PgError::unsupported(format!(
                "the special {type_name} value \"{text}\" is not supported in a parameter"
            )));
        }
        _ => {}
    }
    let (rest, bc) = match strip_suffix_ignore_case(text, " bc") {
        Some(rest) => (rest.trim_end(), true),
        None => (
            strip_suffix_ignore_case(text, " ad").map_or(text, str::trim_end),
            false,
        ),
    };
    let (year, month, day, mut rest) = take_date(rest).ok_or_else(invalid)?;
    let mut micros = 0;
    if let Some(after) = rest.strip_prefix(['T', 't', ' ']) {
        let after = after.trim_start();
        if after.starts_with(|c: char| c.is_ascii_digit()) {
            (micros, rest) = take_clock(after).ok_or_else(invalid)?;
        }
    }
    let zone = parse_zone(rest.trim()).ok_or_else(invalid)?;
    let year = match (bc, year) {
        (true, 0) => return Err(invalid()),
        (true, year) => 1 - year,
        (false, year) => year,
    };
    let date = NaiveDate::from_ymd_opt(year, month, day).ok_or_else(|| {
        PgError::new(
            code::DATETIME_FIELD_OVERFLOW,
            format!("date/time field value out of range: \"{text}\""),
        )
    })?;
    check_date(i64::from(date.num_days_from_ce()) - 719_163)?;
    let local = date
        .and_time(NaiveTime::MIN)
        .checked_add_signed(TimeDelta::microseconds(micros))
        .ok_or_else(timestamp_out_of_range)?;
    Ok(DateTimeText { local, zone })
}

/// The text of a `time` parameter. A zone after it is allowed and ignored, as PostgreSQL's
/// `time` ignores it.
fn parse_time(text: &str) -> Result<NaiveTime, PgError> {
    if text.eq_ignore_ascii_case("allballs") {
        return Ok(NaiveTime::MIN);
    }
    let invalid = || invalid_datetime("time", text);
    let (micros, rest) = take_clock(text).ok_or_else(invalid)?;
    parse_zone(rest.trim()).ok_or_else(invalid)?;
    time_from_micros(micros)
}

/// A number of an interval's text: its digits, and how many of them are after the point.
struct IntervalNumber {
    value: i128,
    scale: u32,
}

impl IntervalNumber {
    fn parse(text: &str) -> Option<Self> {
        let (negative, unsigned) = match text.as_bytes().first()? {
            b'-' => (true, &text[1..]),
            b'+' => (false, &text[1..]),
            _ => (false, text),
        };
        let (int_part, frac_part) = unsigned.split_once('.').unwrap_or((unsigned, ""));
        if (int_part.is_empty() && frac_part.is_empty())
            || int_part.len() + frac_part.len() > 24
            || !int_part
                .bytes()
                .chain(frac_part.bytes())
                .all(|b| b.is_ascii_digit())
        {
            return None;
        }
        let value = int_part
            .bytes()
            .chain(frac_part.bytes())
            .fold(0i128, |acc, d| acc * 10 + i128::from(d - b'0'));
        Some(Self {
            value: if negative { -value } else { value },
            scale: frac_part.len() as u32,
        })
    }

    fn denominator(&self) -> i128 {
        10i128.pow(self.scale)
    }
}

/// `a / b` rounded half away from zero.
fn round_div(a: i128, b: i128) -> i128 {
    let half = b / 2;
    if a >= 0 {
        (a + half) / b
    } else {
        (a - half) / b
    }
}

/// An interval being added up from its text's fields, wide enough that no field overflows.
#[derive(Default)]
struct IntervalSum {
    months: i128,
    days: i128,
    micros: i128,
}

impl IntervalSum {
    /// Adds `number` of `unit`. A fraction of a month is spread over 30 days and of a day over
    /// 24 hours, as PostgreSQL spreads them; a fraction of a year is rounded to months.
    fn add(&mut self, number: &IntervalNumber, unit: &str) -> Option<()> {
        let n = number.value;
        let den = number.denominator();
        let unit = unit.to_ascii_lowercase();
        let micros_per = |micros: i128| Some(round_div(n.checked_mul(micros)?, den));
        let spread_days = |sum: &mut Self, whole_days: i128, rest: i128| -> Option<()> {
            sum.days = sum.days.checked_add(whole_days)?;
            sum.micros = sum
                .micros
                .checked_add(round_div(rest.checked_mul(i128::from(DAY_MICROS))?, den))?;
            Some(())
        };
        match unit.as_str() {
            "microsecond" | "microseconds" | "us" | "usec" | "usecs" | "microsecon" => {
                self.micros = self.micros.checked_add(micros_per(1)?)?;
            }
            "millisecond" | "milliseconds" | "ms" | "msec" | "msecs" | "millisecon" => {
                self.micros = self.micros.checked_add(micros_per(1000)?)?;
            }
            "second" | "seconds" | "s" | "sec" | "secs" => {
                self.micros = self.micros.checked_add(micros_per(1_000_000)?)?;
            }
            "minute" | "minutes" | "m" | "min" | "mins" => {
                self.micros = self
                    .micros
                    .checked_add(micros_per(i128::from(MINUTE_MICROS))?)?;
            }
            "hour" | "hours" | "h" | "hr" | "hrs" => {
                self.micros = self
                    .micros
                    .checked_add(micros_per(i128::from(HOUR_MICROS))?)?;
            }
            "day" | "days" | "d" => spread_days(self, n / den, n % den)?,
            "week" | "weeks" | "w" => {
                let n = n.checked_mul(7)?;
                spread_days(self, n / den, n % den)?;
            }
            "month" | "months" | "mon" | "mons" => {
                self.months = self.months.checked_add(n / den)?;
                let days = (n % den).checked_mul(30)?;
                spread_days(self, days / den, days % den)?;
            }
            "year" | "years" | "y" | "yr" | "yrs" => {
                self.months = self
                    .months
                    .checked_add(round_div(n.checked_mul(12)?, den))?;
            }
            "decade" | "decades" | "dec" | "decs" => {
                self.months = self
                    .months
                    .checked_add(round_div(n.checked_mul(120)?, den))?;
            }
            "century" | "centuries" | "c" | "cent" => {
                self.months = self
                    .months
                    .checked_add(round_div(n.checked_mul(1200)?, den))?;
            }
            "millennium" | "millennia" | "mil" | "mils" => {
                self.months = self
                    .months
                    .checked_add(round_div(n.checked_mul(12_000)?, den))?;
            }
            _ => return None,
        }
        Some(())
    }
}

fn is_interval_unit(word: &str) -> bool {
    IntervalSum::default()
        .add(&IntervalNumber { value: 0, scale: 0 }, word)
        .is_some()
}

/// A time of an interval's text, `[-]H:MM[:SS[.f]]` or `MM:SS.f`, in microseconds; its hours
/// are not bounded.
fn interval_clock(text: &str) -> Option<i128> {
    let (negative, unsigned) = match text.as_bytes().first()? {
        b'-' => (true, &text[1..]),
        b'+' => (false, &text[1..]),
        _ => (false, text),
    };
    let fields: Vec<&str> = unsigned.split(':').collect();
    let whole = |f: &str| -> Option<i128> {
        (!f.is_empty() && f.len() <= 12 && f.bytes().all(|b| b.is_ascii_digit()))
            .then(|| f.parse().ok())
            .flatten()
    };
    let seconds = |f: &str| -> Option<i128> {
        let number = IntervalNumber::parse(f).filter(|_| !f.starts_with(['-', '+']))?;
        Some(round_div(number.value * 1_000_000, number.denominator()))
    };
    let micros = match fields.as_slice() {
        [minutes, secs] if secs.contains('.') => {
            whole(minutes)? * i128::from(MINUTE_MICROS) + seconds(secs)?
        }
        [hours, minutes] => {
            whole(hours)? * i128::from(HOUR_MICROS) + whole(minutes)? * i128::from(MINUTE_MICROS)
        }
        [hours, minutes, secs] => {
            whole(hours)? * i128::from(HOUR_MICROS)
                + whole(minutes)? * i128::from(MINUTE_MICROS)
                + seconds(secs)?
        }
        _ => return None,
    };
    Some(if negative { -micros } else { micros })
}

/// An interval's ISO 8601 text after its `P`: `1Y2M3DT4H5M6.5S` and the like.
fn parse_iso_interval(text: &str, sum: &mut IntervalSum) -> Option<()> {
    let mut rest = text;
    let mut time = false;
    if rest.is_empty() {
        return None;
    }
    while !rest.is_empty() {
        if let Some(after) = rest.strip_prefix(['T', 't']) {
            if time {
                return None;
            }
            time = true;
            rest = after;
            continue;
        }
        let len = rest
            .find(|c: char| !(c.is_ascii_digit() || matches!(c, '.' | '-' | '+')))
            .unwrap_or(rest.len());
        let number = IntervalNumber::parse(&rest[..len])?;
        let designator = rest[len..].chars().next()?.to_ascii_uppercase();
        let unit = match (designator, time) {
            ('Y', false) => "year",
            ('M', false) => "month",
            ('W', false) => "week",
            ('D', false) => "day",
            ('H', true) => "hour",
            ('M', true) => "minute",
            ('S', true) => "second",
            _ => return None,
        };
        sum.add(&number, unit)?;
        rest = &rest[len + 1..];
    }
    Some(())
}

/// The text of an `interval` parameter, as PostgreSQL reads it: fields such as `1 year 2 mons
/// 3 days 04:05:06.5`, `@ 1 day ago`, `1-2` for years and months, a bare number of seconds,
/// or ISO 8601's `P1Y2M3DT4H5M6S`. Every field is added up in integers, never in floating
/// point.
fn parse_interval(text: &str) -> Result<PgInterval, PgError> {
    let invalid = || invalid_datetime("interval", text);
    let trimmed = text.trim();
    let lower = trimmed.to_ascii_lowercase();
    if matches!(lower.as_str(), "infinity" | "+infinity" | "-infinity") {
        return Err(infinite("interval"));
    }
    let mut sum = IntervalSum::default();
    if let Some(iso) = trimmed.strip_prefix(['P', 'p']) {
        parse_iso_interval(iso, &mut sum).ok_or_else(invalid)?;
    } else {
        let mut tokens: Vec<&str> = trimmed
            .strip_prefix('@')
            .unwrap_or(trimmed)
            .split_whitespace()
            .collect();
        let ago = tokens.last().is_some_and(|t| t.eq_ignore_ascii_case("ago"));
        if ago {
            tokens.pop();
        }
        if tokens.is_empty() {
            return Err(invalid());
        }
        let mut i = 0;
        while i < tokens.len() {
            let token = tokens[i];
            i += 1;
            if token.contains(':') {
                sum.micros = sum
                    .micros
                    .checked_add(interval_clock(token).ok_or_else(invalid)?)
                    .ok_or_else(interval_out_of_range)?;
                continue;
            }
            let unsigned = token.trim_start_matches(['-', '+']);
            if let Some((years, months)) = unsigned.split_once('-') {
                // SQL's year-month form, `1-2`.
                let years = IntervalNumber::parse(years).filter(|n| n.scale == 0 && n.value >= 0);
                let months = IntervalNumber::parse(months).filter(|n| n.scale == 0 && n.value >= 0);
                let (Some(years), Some(months)) = (years, months) else {
                    return Err(invalid());
                };
                let total = years.value * 12 + months.value;
                sum.months += if token.starts_with('-') {
                    -total
                } else {
                    total
                };
                continue;
            }
            let len = token
                .find(|c: char| !(c.is_ascii_digit() || matches!(c, '.' | '-' | '+')))
                .unwrap_or(token.len());
            let number = IntervalNumber::parse(&token[..len]).ok_or_else(invalid)?;
            let unit = if len < token.len() {
                &token[len..]
            } else if tokens.get(i).is_some_and(|t| is_interval_unit(t)) {
                i += 1;
                tokens[i - 1]
            } else if tokens.get(i).is_some_and(|t| t.contains(':')) {
                // SQL's day-time form, `1 02:03:04`.
                "day"
            } else {
                "second"
            };
            sum.add(&number, unit).ok_or_else(invalid)?;
        }
        if ago {
            sum.months = -sum.months;
            sum.days = -sum.days;
            sum.micros = -sum.micros;
        }
    }
    Ok(PgInterval {
        months: i32::try_from(sum.months).map_err(|_| interval_out_of_range())?,
        days: i32::try_from(sum.days).map_err(|_| interval_out_of_range())?,
        micros: i64::try_from(sum.micros).map_err(|_| interval_out_of_range())?,
    })
}

/// The elements of a one-dimensional array's text, `{a,"b c",NULL}`. Only an element written
/// without quotes or escapes can be the null token.
fn parse_array_text(text: &str) -> Result<Vec<Option<String>>, PgError> {
    let invalid = || invalid_input("array", text);
    let inner = text
        .trim()
        .strip_prefix('{')
        .and_then(|t| t.strip_suffix('}'))
        .ok_or_else(invalid)?;
    let mut elements = Vec::new();
    if inner.trim().is_empty() {
        return Ok(elements);
    }
    let mut chars = inner.chars().peekable();
    loop {
        if elements.len() >= MAX_ARRAY_PARAM_ELEMENTS {
            return Err(too_many_elements());
        }
        while chars.peek().is_some_and(|c| c.is_whitespace()) {
            chars.next();
        }
        let mut element = String::new();
        let quoted = chars.peek() == Some(&'"');
        let mut escaped = false;
        if quoted {
            chars.next();
            loop {
                match chars.next() {
                    Some('\\') => element.push(chars.next().ok_or_else(invalid)?),
                    Some('"') => break,
                    Some(c) => element.push(c),
                    None => return Err(invalid()),
                }
            }
        } else {
            // The length up to the last character that trailing whitespace does not follow,
            // or that was escaped.
            let mut kept = 0;
            while let Some(&c) = chars.peek() {
                match c {
                    ',' => break,
                    '{' => {
                        return Err(PgError::unsupported(
                            "array parameters of more than one dimension are not supported",
                        ));
                    }
                    '}' | '"' => return Err(invalid()),
                    _ => {}
                }
                chars.next();
                if c == '\\' {
                    element.push(chars.next().ok_or_else(invalid)?);
                    escaped = true;
                    kept = element.len();
                    continue;
                }
                element.push(c);
                if !c.is_whitespace() {
                    kept = element.len();
                }
            }
            element.truncate(kept);
            if element.is_empty() && !escaped {
                return Err(invalid());
            }
        }
        elements.push(
            if !quoted && !escaped && element.eq_ignore_ascii_case("null") {
                None
            } else {
                Some(element)
            },
        );
        while chars.peek().is_some_and(|c| c.is_whitespace()) {
            chars.next();
        }
        match chars.next() {
            Some(',') => continue,
            None => break,
            Some(_) => return Err(invalid()),
        }
    }
    Ok(elements)
}

/// `value` as a Spark SQL string literal, which Lakeserve's lexer reads back as `value`: a
/// backslash and a quote are escaped by a backslash.
pub(crate) fn spark_string(value: &str) -> String {
    let mut out = String::with_capacity(value.len() + 2);
    out.push('\'');
    for c in value.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '\'' => out.push_str("\\'"),
            c => out.push(c),
        }
    }
    out.push('\'');
    out
}

/// Seconds of a count of microseconds, as a decimal literal's text with six places.
fn decimal_seconds(micros: i64) -> String {
    let sign = if micros < 0 { "-" } else { "" };
    let micros = micros.unsigned_abs();
    format!("{sign}{}.{:06}", micros / 1_000_000, micros % 1_000_000)
}

/// A parameter's value as a Spark SQL literal of its type, written from the decoded value and
/// never from what the client sent, so that no value can change the statement around it.
pub(crate) fn render_literal(value: &Value, oid: u32) -> String {
    match value {
        Value::Null => format!("CAST(NULL AS {})", spark_type_of(oid)),
        Value::Bool(b) => if *b { "TRUE" } else { "FALSE" }.into(),
        Value::Int(i, ty) => {
            let suffix = match *ty {
                oid::INT2 => "S",
                oid::INT4 => "",
                _ => "L",
            };
            if *i == i64::MIN {
                "(-9223372036854775807L - 1L)".into()
            } else if *i < 0 {
                format!("(-{}{suffix})", i.unsigned_abs())
            } else {
                format!("{i}{suffix}")
            }
        }
        Value::Float(f, ty) => {
            let target = if *ty == oid::FLOAT4 {
                "FLOAT"
            } else {
                "DOUBLE"
            };
            let text = if f.is_nan() {
                "NaN".to_string()
            } else if f.is_infinite() {
                if *f > 0.0 { "Infinity" } else { "-Infinity" }.to_string()
            } else {
                format!("{f:e}")
            };
            format!("CAST('{text}' AS {target})")
        }
        Value::Numeric(text) => {
            // The text was written by the decoder, in digits that fit a decimal.
            let (precision, scale) = numeric_precision(text);
            format!("CAST('{text}' AS DECIMAL({precision},{scale}))")
        }
        Value::Text(text) => spark_string(text),
        Value::Bytes(bytes) => {
            let mut out = String::with_capacity(bytes.len() * 2 + 3);
            out.push_str("X'");
            for b in bytes {
                let _ = write!(out, "{b:02X}");
            }
            out.push('\'');
            out
        }
        Value::Date(date) => format!("DATE '{}'", date.format("%Y-%m-%d")),
        Value::Time(time) => format!("CAST('{}' AS TIME)", time.format("%H:%M:%S%.6f")),
        Value::Timestamp(t) => format!("TIMESTAMP_NTZ '{}'", t.format("%Y-%m-%d %H:%M:%S%.6f")),
        Value::Timestamptz(t) => {
            format!(
                "TIMESTAMP '{}+00:00'",
                t.naive_utc().format("%Y-%m-%d %H:%M:%S%.6f")
            )
        }
        Value::Interval {
            months,
            days,
            micros,
        } => {
            // Months, days and time stay apart, as in PostgreSQL: a day is not 24 hours across a
            // change of offset. The decoder has checked that the time fits Lakeserve's.
            format!(
                "make_interval(0, {}, 0, {}, {}, {}, CAST('{}' AS DECIMAL(8,6)))",
                int_literal(*months),
                int_literal(*days),
                micros / HOUR_MICROS,
                micros % HOUR_MICROS / MINUTE_MICROS,
                decimal_seconds(micros % MINUTE_MICROS)
            )
        }
        Value::Array(values, element) => {
            if values.is_empty() {
                format!(
                    "CAST(array() AS {})",
                    spark_type_of(type_info(*element).map_or(oid::TEXT_ARRAY, |t| t.array))
                )
            } else {
                let mut out = String::from("array(");
                for (i, value) in values.iter().enumerate() {
                    if i > 0 {
                        out.push_str(", ");
                    }
                    out.push_str(&render_literal(value, *element));
                }
                out.push(')');
                out
            }
        }
    }
}

/// The Spark literal of the value that PostgreSQL reads from `text` as a value of type `oid`,
/// so that what PostgreSQL refuses fails and what it takes keeps its meaning, rather than
/// Spark reading the text by its own rules or, without ANSI mode, as NULL. `None` for a type
/// whose text Lakeserve takes as it is, such as `text`. A `timestamptz` without an offset is
/// of the session's time zone, which Lakeserve's session shares.
pub(crate) fn typed_literal(oid: u32, text: &str) -> Result<Option<String>, PgError> {
    let Some(info) = type_info(oid).filter(|t| t.element != 0) else {
        return scalar_literal(oid, text);
    };
    if !scalar_param_supported(info.element) {
        return Ok(None);
    }
    let elements = parse_array_text(text)?;
    if elements.is_empty() {
        return Ok(Some(format!("CAST(array() AS {})", spark_type_of(oid))));
    }
    let mut out = String::from("array(");
    for (i, element) in elements.iter().enumerate() {
        if i > 0 {
            out.push_str(", ");
        }
        match element {
            None => out.push_str(&render_literal(&Value::Null, info.element)),
            Some(element) => out.push_str(
                &scalar_literal(info.element, element)?.unwrap_or_else(|| spark_string(element)),
            ),
        }
    }
    out.push(')');
    Ok(Some(out))
}

/// [`typed_literal`] of a type that is not an array.
fn scalar_literal(oid: u32, text: &str) -> Result<Option<String>, PgError> {
    let trimmed = text.trim();
    if matches!(oid, oid::DATE | oid::TIMESTAMP | oid::TIMESTAMPTZ)
        && let Some(special) = special_datetime(oid, trimmed)
    {
        return Ok(Some(special.to_string()));
    }
    match oid {
        oid::TEXT
        | oid::VARCHAR
        | oid::BPCHAR
        | oid::NAME
        | oid::UNKNOWN
        | oid::CHAR
        | oid::OID
        | oid::REGPROC
        | oid::REGCLASS
        | oid::REGTYPE => Ok(None),
        oid::TIMESTAMPTZ => {
            let parsed = parse_datetime(trimmed, "timestamp with time zone")?;
            Ok(Some(if parsed.zone.is_some() {
                render_literal(&Value::Timestamptz(parsed.instant(&chrono_tz::UTC)?), oid)
            } else {
                format!(
                    "CAST(TIMESTAMP_NTZ '{}' AS TIMESTAMP)",
                    parsed.local.format("%Y-%m-%d %H:%M:%S%.6f")
                )
            }))
        }
        oid if scalar_param_supported(oid) => Ok(Some(render_literal(
            &decode_text(oid, text, &chrono_tz::UTC)?,
            oid,
        ))),
        _ => Ok(None),
    }
}

/// PostgreSQL's special values of dates and times that Lakeserve can give.
fn special_datetime(oid: u32, text: &str) -> Option<&'static str> {
    Some(match (oid, text.to_ascii_lowercase().as_str()) {
        (oid::TIMESTAMPTZ, "now") => "current_timestamp()",
        (oid::TIMESTAMPTZ, "today") => "CAST(current_date() AS TIMESTAMP)",
        (oid::TIMESTAMPTZ, "tomorrow") => "CAST(date_add(current_date(), 1) AS TIMESTAMP)",
        (oid::TIMESTAMPTZ, "yesterday") => "CAST(date_sub(current_date(), 1) AS TIMESTAMP)",
        (oid::TIMESTAMPTZ, "epoch") => "TIMESTAMP '1970-01-01 00:00:00+00:00'",
        (oid::TIMESTAMP, "now") => "CAST(current_timestamp() AS TIMESTAMP_NTZ)",
        (oid::TIMESTAMP, "today") => "CAST(current_date() AS TIMESTAMP_NTZ)",
        (oid::TIMESTAMP, "tomorrow") => "CAST(date_add(current_date(), 1) AS TIMESTAMP_NTZ)",
        (oid::TIMESTAMP, "yesterday") => "CAST(date_sub(current_date(), 1) AS TIMESTAMP_NTZ)",
        (oid::TIMESTAMP, "epoch") => "TIMESTAMP_NTZ '1970-01-01 00:00:00'",
        (oid::DATE, "now" | "today") => "current_date()",
        (oid::DATE, "tomorrow") => "date_add(current_date(), 1)",
        (oid::DATE, "yesterday") => "date_sub(current_date(), 1)",
        (oid::DATE, "epoch") => "DATE '1970-01-01'",
        _ => return None,
    })
}

/// The Spark literal of the value that a quoted `text` writes into a column of `field`, read
/// as PostgreSQL reads a value of the column's type: a number is rounded to the column's scale
/// and must fit its precision. `None` for a column whose values Lakeserve takes as text.
pub(crate) fn column_literal(field: &Field, text: &str) -> Result<Option<String>, PgError> {
    let data_type = match field.data_type() {
        DataType::Dictionary(_, value) => value.as_ref(),
        other => other,
    };
    let (oid, _) = pg_type_of(field);
    if matches!(oid, oid::JSON | oid::JSONB) && !data_type.is_string() {
        return Ok(None);
    }
    match data_type {
        DataType::Decimal128(precision, scale) if *scale >= 0 => {
            let Value::Numeric(number) = decode_text(oid::NUMERIC, text, &chrono_tz::UTC)? else {
                return Err(invalid_input("numeric", text));
            };
            let number = fit_decimal(&number, *precision, *scale as u8)?;
            return Ok(Some(format!(
                "CAST('{number}' AS DECIMAL({precision},{scale}))"
            )));
        }
        DataType::Int8 => {
            let value = decode_text(oid::INT2, text, &chrono_tz::UTC)?;
            if let Value::Int(n, _) = value
                && i8::try_from(n).is_err()
            {
                return Err(PgError::new(
                    code::NUMERIC_VALUE_OUT_OF_RANGE,
                    format!("value \"{text}\" is out of range for type tinyint"),
                ));
            }
            return Ok(Some(format!(
                "CAST({} AS TINYINT)",
                render_literal(&value, oid::INT2)
            )));
        }
        _ => {}
    }
    let Some(literal) = typed_literal(oid, text)? else {
        return Ok(None);
    };
    Ok(Some(match spark_cast_type(data_type) {
        Some(spark) => format!("CAST({literal} AS {spark})"),
        None => literal,
    }))
}

/// A number written out in digits, rounded half away from zero to `scale` places as
/// PostgreSQL rounds a value into `numeric(precision, scale)`, or the error of one too large
/// for it.
fn fit_decimal(number: &str, precision: u8, scale: u8) -> Result<String, PgError> {
    let (negative, unsigned) = match number.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, number.strip_prefix('+').unwrap_or(number)),
    };
    let (int_part, frac_part) = unsigned.split_once('.').unwrap_or((unsigned, ""));
    let scale = usize::from(scale);
    let mut digits: Vec<u8> = int_part.bytes().collect();
    digits.extend(frac_part.bytes().take(scale));
    digits.extend(std::iter::repeat_n(
        b'0',
        scale.saturating_sub(frac_part.len()),
    ));
    if frac_part.as_bytes().get(scale).is_some_and(|d| *d >= b'5') {
        let mut i = digits.len();
        loop {
            if i == 0 {
                digits.insert(0, b'1');
                break;
            }
            i -= 1;
            if digits[i] == b'9' {
                digits[i] = b'0';
            } else {
                digits[i] += 1;
                break;
            }
        }
    }
    let (int_digits, frac_digits) = digits.split_at(digits.len() - scale);
    let int_digits = std::str::from_utf8(int_digits).unwrap_or("0");
    let frac_digits = std::str::from_utf8(frac_digits).unwrap_or("");
    let int_digits = int_digits.trim_start_matches('0');
    let allowed = usize::from(precision).saturating_sub(scale);
    if int_digits.len() > allowed {
        return Err(PgError::new(
            code::NUMERIC_VALUE_OUT_OF_RANGE,
            "numeric field overflow",
        )
        .with_hint(format!(
            "A field with precision {precision}, scale {scale} must round to an absolute value less than 10^{allowed}."
        )));
    }
    let zero = int_digits.is_empty() && frac_digits.bytes().all(|d| d == b'0');
    let sign = if negative && !zero { "-" } else { "" };
    let int_digits = if int_digits.is_empty() {
        "0"
    } else {
        int_digits
    };
    Ok(if scale == 0 {
        format!("{sign}{int_digits}")
    } else {
        format!("{sign}{int_digits}.{frac_digits}")
    })
}

/// The seconds of an interval, as PostgreSQL's `EXTRACT(EPOCH FROM interval)` counts them: a
/// year as 365.25 days and a month as 30, written as a Spark `DOUBLE`.
pub(crate) fn interval_epoch(months: i32, days: i32, micros: i64) -> String {
    let months = i128::from(months);
    let total = i128::from(micros)
        + i128::from(days) * i128::from(DAY_MICROS)
        + (months % 12) * 30 * i128::from(DAY_MICROS)
        + (months / 12) * 31_557_600 * 1_000_000;
    let sign = if total < 0 { "-" } else { "" };
    let total = total.unsigned_abs();
    format!(
        "CAST('{sign}{}.{:06}' AS DOUBLE)",
        total / 1_000_000,
        total % 1_000_000
    )
}

/// [`interval_epoch`] of an interval's text, as PostgreSQL reads it.
pub(crate) fn interval_text_epoch(text: &str) -> Result<String, PgError> {
    let interval = parse_interval(text)?;
    Ok(interval_epoch(
        interval.months,
        interval.days,
        interval.micros,
    ))
}

/// The Spark literal of the interval of `text` times `factor`, as PostgreSQL multiplies an
/// interval by an integer: each of its months, days and time.
pub(crate) fn scaled_interval_literal(text: &str, factor: i64) -> Result<String, PgError> {
    let interval = parse_interval(text)?;
    let scale = |field: i64| -> Result<i32, PgError> {
        field
            .checked_mul(factor)
            .and_then(|f| i32::try_from(f).ok())
            .ok_or_else(interval_out_of_range)
    };
    let months = scale(i64::from(interval.months))?;
    let days = scale(i64::from(interval.days))?;
    let micros = interval
        .micros
        .checked_mul(factor)
        .ok_or_else(interval_out_of_range)?;
    Ok(render_literal(
        &interval_value(months, days, micros)?,
        oid::INTERVAL,
    ))
}

/// The months, days and microseconds of an interval that [`render_literal`] wrote.
pub(crate) fn rendered_interval(literal: &str) -> Option<(i32, i32, i64)> {
    let inner = literal
        .strip_prefix("make_interval(0, ")?
        .strip_suffix(" AS DECIMAL(8,6)))")?;
    let mut fields = inner.split(", ");
    let int = |field: Option<&str>| -> Option<i64> {
        let field = field?;
        if field == "(-2147483647 - 1)" {
            return Some(i64::from(i32::MIN));
        }
        field.parse().ok()
    };
    let months = i32::try_from(int(fields.next())?).ok()?;
    let _weeks = int(fields.next())?;
    let days = i32::try_from(int(fields.next())?).ok()?;
    let hours = int(fields.next())?;
    let minutes = int(fields.next())?;
    let seconds = fields.next()?.strip_prefix("CAST('")?.strip_suffix('\'')?;
    let negative = seconds.starts_with('-');
    let (whole, fraction) = seconds.trim_start_matches('-').split_once('.')?;
    let mut second_micros =
        whole.parse::<i64>().ok()? * 1_000_000 + fraction.parse::<i64>().ok()?;
    if negative {
        second_micros = -second_micros;
    }
    Some((
        months,
        days,
        hours * HOUR_MICROS + minutes * MINUTE_MICROS + second_micros,
    ))
}

/// An `int` as a Spark literal of that type, the least of them included.
fn int_literal(value: i32) -> String {
    if value == i32::MIN {
        "(-2147483647 - 1)".into()
    } else {
        value.to_string()
    }
}

/// The most microseconds an interval's time may hold in Lakeserve, whose intervals count
/// nanoseconds in 64 bits.
const MAX_INTERVAL_MICROS: i64 = i64::MAX / 1000;

/// An interval that Lakeserve can hold exactly, or the error of one it cannot.
fn interval_value(months: i32, days: i32, micros: i64) -> Result<Value, PgError> {
    if micros.unsigned_abs() > MAX_INTERVAL_MICROS.unsigned_abs() {
        return Err(PgError::new(
            INTERVAL_FIELD_OVERFLOW,
            "interval out of range: Lakeserve's intervals hold at most 2562047 hours besides their days and months",
        ));
    }
    Ok(Value::Interval {
        months,
        days,
        micros,
    })
}

/// The precision and scale of a numeric written out in digits, for its decimal type.
fn numeric_precision(text: &str) -> (usize, usize) {
    let unsigned = text.trim_start_matches(['-', '+']);
    let (int_part, frac_part) = unsigned.split_once('.').unwrap_or((unsigned, ""));
    let integer = int_part.trim_start_matches('0').len();
    let scale = frac_part.len();
    ((integer + scale).max(1), scale)
}

#[cfg(test)]
#[expect(clippy::unwrap_used, clippy::panic)]
mod tests {
    use super::*;

    #[test]
    fn floats_are_written_as_postgres_writes_them() {
        assert_eq!(format_float(1.5, false), "1.5");
        assert_eq!(format_float(1e300, false), "1e+300");
        assert_eq!(format_float(1.5e-7, false), "1.5e-07");
        assert_eq!(format_float(0.1, false), "0.1");
        assert_eq!(format_float(f64::from(0.1f32), true), "0.1");
        assert_eq!(format_float(123456789.0, false), "123456789");
        assert_eq!(format_float(f64::NEG_INFINITY, false), "-Infinity");
    }

    #[test]
    fn numerics_round_trip_through_the_binary_form() {
        for text in [
            "0",
            "1",
            "-1",
            "123.45",
            "0.0001",
            "10000",
            "123456789.123456789",
            "-0.5",
            "100.10",
        ] {
            let mut bytes = BytesMut::new();
            numeric_to_binary(text, &mut bytes).unwrap();
            assert_eq!(numeric_from_binary(&bytes).unwrap(), text, "{text}");
        }
        let mut bytes = BytesMut::new();
        numeric_to_binary("123.45", &mut bytes).unwrap();
        // Two digits, 0123 and 4500, weight 0, positive, scale 2.
        assert_eq!(&bytes[..], &[0, 2, 0, 0, 0, 0, 0, 2, 0, 123, 0x11, 0x94]);
        assert!(numeric_to_binary("1;DROP", &mut BytesMut::new()).is_err());
    }

    #[test]
    fn intervals_and_timestamps_are_written_in_postgres_style() {
        assert_eq!(
            format_interval(IntervalMonthDayNano::new(
                14,
                3,
                4 * 3_600_000_000_000 + 5_000_000_000
            )),
            "1 year 2 mons 3 days 04:00:05"
        );
        assert_eq!(
            format_interval(IntervalMonthDayNano::new(0, 0, 0)),
            "00:00:00"
        );
        assert_eq!(
            format_interval(IntervalMonthDayNano::new(0, 1, -1_500_000_000)),
            "1 day -00:00:01.5"
        );
        assert_eq!(format_timestamp(0, None).unwrap(), "1970-01-01 00:00:00");
        assert_eq!(
            format_timestamp(1_500_000, Some(&chrono_tz::Asia::Kolkata)).unwrap(),
            "1970-01-01 05:30:01.5+05:30"
        );
        assert_eq!(
            format_timestamp(0, Some(&chrono_tz::UTC)).unwrap(),
            "1970-01-01 00:00:00+00"
        );
        assert_eq!(format_date(-719_163).unwrap(), "0001-12-31 BC");
        assert_eq!(format_date(-719_528).unwrap(), "0001-01-01 BC");
    }

    #[test]
    fn parameters_decode_from_text_and_binary() {
        assert_eq!(
            decode_text(oid::INT4, " 42 ", &chrono_tz::UTC).unwrap(),
            Value::Int(42, oid::INT4)
        );
        assert!(decode_text(oid::INT2, "70000", &chrono_tz::UTC).is_err());
        assert!(decode_text(oid::INT8, "1 OR 1=1", &chrono_tz::UTC).is_err());
        assert_eq!(
            decode_binary(oid::INT8, &7i64.to_be_bytes()).unwrap(),
            Value::Int(7, oid::INT8)
        );
        assert_eq!(
            decode_text(oid::TIMESTAMPTZ, "2026-01-01 05:00:00+05", &chrono_tz::UTC).unwrap(),
            Value::Timestamptz(DateTime::from_timestamp(1_767_225_600, 0).unwrap())
        );
        assert_eq!(
            decode_text(1007, "{1,NULL, 3}", &chrono_tz::UTC).unwrap(),
            Value::Array(vec![Value::Int(1, 23), Value::Null, Value::Int(3, 23)], 23)
        );
        assert_eq!(
            decode_text(1009, r#"{"a,b","c\"d",NULL,"NULL"}"#, &chrono_tz::UTC).unwrap(),
            Value::Array(
                vec![
                    Value::Text("a,b".into()),
                    Value::Text("c\"d".into()),
                    Value::Null,
                    Value::Text("NULL".into())
                ],
                25
            )
        );
        assert_eq!(
            decode_text(oid::BYTEA, "\\x0aff", &chrono_tz::UTC).unwrap(),
            Value::Bytes(vec![10, 255])
        );
    }

    #[test]
    fn bytea_text_is_read_as_postgresql_reads_it() {
        let bytes = |text: &str| decode_bytea_text(text).ok();
        assert_eq!(bytes("\\xA B"), None);
        assert_eq!(bytes("\\xa"), None);
        assert_eq!(bytes("\\x+f"), None);
        assert_eq!(bytes("\\x0a ff\n10"), Some(vec![10, 255, 16]));
        assert_eq!(bytes(" \\x00"), None);
        assert_eq!(bytes("a\\\\b\\377"), Some(vec![b'a', b'\\', b'b', 255]));
        assert_eq!(bytes("\\400"), None);
        assert_eq!(bytes("\\+77"), None);
        assert_eq!(bytes("\\x\u{e9}"), None);
    }

    #[test]
    fn literals_are_written_from_values() {
        assert_eq!(
            render_literal(&Value::Int(-5, oid::INT8), oid::INT8),
            "(-5L)"
        );
        assert_eq!(
            render_literal(&Value::Text("it's \\".into()), oid::TEXT),
            r"'it\'s \\'"
        );
        assert_eq!(render_literal(&Value::Null, oid::INT4), "CAST(NULL AS INT)");
        assert_eq!(
            render_literal(&Value::Numeric("-12.340".into()), oid::NUMERIC),
            "CAST('-12.340' AS DECIMAL(5,3))"
        );
        assert_eq!(
            render_literal(&Value::Bytes(vec![1, 171]), oid::BYTEA),
            "X'01AB'"
        );
    }

    fn utc() -> Tz {
        chrono_tz::UTC
    }

    fn encode_one(array: ArrayRef, binary: bool) -> Result<Vec<u8>, PgError> {
        let field: FieldRef = Arc::new(Field::new("c", array.data_type().clone(), true));
        let (oid, _) = pg_type_of(&field);
        let encoder =
            ColumnEncoder::try_new(&field, &array, oid, binary, &EncodeContext::default())?;
        let mut out = BytesMut::new();
        encoder.write(0, &mut out)?;
        Ok(out.to_vec())
    }

    fn text_of_one(array: ArrayRef) -> String {
        String::from_utf8(encode_one(array, false).unwrap()).unwrap()
    }

    #[test]
    fn numeric_parameters_keep_their_value_or_fail() {
        // An exponent sets the precision of the number it makes.
        let value = decode_text(oid::NUMERIC, "1e3", &utc()).unwrap();
        assert_eq!(value, Value::Numeric("1000".into()));
        assert_eq!(
            render_literal(&value, oid::NUMERIC),
            "CAST('1000' AS DECIMAL(4,0))"
        );
        assert_eq!(
            decode_text(oid::NUMERIC, "-1.50E-2", &utc()).unwrap(),
            Value::Numeric("-0.0150".into())
        );
        // PostgreSQL's special values are refused in both formats, never made a number.
        for text in ["NaN", "Infinity", "-inf"] {
            let error = decode_text(oid::NUMERIC, text, &utc()).unwrap_err();
            assert_eq!(error.code, code::FEATURE_NOT_SUPPORTED, "{text}");
        }
        for sign in [0xC000u16, 0xD000, 0xF000] {
            let mut bytes = vec![0, 0, 0, 0];
            bytes.extend(sign.to_be_bytes());
            bytes.extend([0, 0]);
            let error = decode_binary(oid::NUMERIC, &bytes).unwrap_err();
            assert_eq!(error.code, code::FEATURE_NOT_SUPPORTED, "{sign:x}");
        }
        // Too many digits for a decimal fails rather than being clamped.
        let error = decode_text(oid::NUMERIC, "1e40", &utc()).unwrap_err();
        assert_eq!(error.code, code::NUMERIC_VALUE_OUT_OF_RANGE);
        // Huge exponents are refused at once, without expanding them.
        let started = std::time::Instant::now();
        for text in [
            "1e1000000000",
            "1e-1000000000",
            "1e131000",
            "1e-20000",
            "9e2147483647",
        ] {
            assert!(decode_text(oid::NUMERIC, text, &utc()).is_err(), "{text}");
        }
        let mut out = BytesMut::new();
        numeric_to_binary("1e131000", &mut out).unwrap();
        assert_eq!(&out[..8], &[0, 1, 0x7f, 0xee, 0, 0, 0, 0]);
        assert!(started.elapsed() < std::time::Duration::from_secs(1));
        // The binary form is checked: its length, digits and sign.
        assert!(decode_binary(oid::NUMERIC, &[0, 1, 0, 0, 0, 0, 0, 0, 0x27, 0x10]).is_err());
        assert!(decode_binary(oid::NUMERIC, &[0, 1, 0, 0, 0, 0, 0, 0, 0, 1, 0]).is_err());
        assert!(decode_binary(oid::NUMERIC, &[0, 0, 0, 0, 0x12, 0x34, 0, 0]).is_err());
        assert!(decode_binary(oid::NUMERIC, &[0, 0, 0, 0, 0, 0, 0x40, 0]).is_err());
        // A weight past what a decimal holds fails without writing out its digits.
        let error = decode_binary(oid::NUMERIC, &[0, 1, 0x7f, 0xff, 0, 0, 0, 0, 0, 1]).unwrap_err();
        assert_eq!(error.code, code::NUMERIC_VALUE_OUT_OF_RANGE);
        // Digits hidden by the scale are dropped, as PostgreSQL's numeric_recv drops them.
        assert_eq!(
            decode_binary(oid::NUMERIC, &[0, 2, 0, 0, 0, 0, 0, 1, 0, 1, 0x11, 0x94]).unwrap(),
            Value::Numeric("1.4".into())
        );
        let mut out = BytesMut::new();
        numeric_to_binary("Infinity", &mut out).unwrap();
        assert_eq!(&out[..], &[0, 0, 0, 0, 0xD0, 0, 0, 0]);
    }

    #[test]
    fn binary_array_headers_are_checked_whole() {
        let header = |dims: i32, flags: i32, element: u32| {
            let mut b = Vec::new();
            b.extend(dims.to_be_bytes());
            b.extend(flags.to_be_bytes());
            b.extend(element.to_be_bytes());
            b
        };
        let mut good = header(1, 0, oid::INT4);
        good.extend(2i32.to_be_bytes());
        good.extend(1i32.to_be_bytes());
        for v in [5i32, 6] {
            good.extend(4i32.to_be_bytes());
            good.extend(v.to_be_bytes());
        }
        assert_eq!(
            decode_binary(1007, &good).unwrap(),
            Value::Array(vec![Value::Int(5, 23), Value::Int(6, 23)], 23)
        );
        let invalid = code::INVALID_PARAMETER_VALUE;
        // A count that the body cannot hold fails before anything is reserved for it.
        let mut huge = header(1, 0, oid::INT4);
        huge.extend(i32::MAX.to_be_bytes());
        huge.extend(1i32.to_be_bytes());
        assert_eq!(decode_binary(1007, &huge).unwrap_err().code, invalid);
        // Trailing bytes, after the elements or an empty header.
        let mut trailing = good.clone();
        trailing.push(0);
        assert_eq!(decode_binary(1007, &trailing).unwrap_err().code, invalid);
        assert_eq!(
            decode_binary(1007, &header(0, 0, oid::INT4)).unwrap(),
            Value::Array(vec![], 23)
        );
        let mut empty = header(0, 0, oid::INT4);
        empty.extend([0, 0, 0, 0]);
        assert_eq!(decode_binary(1007, &empty).unwrap_err().code, invalid);
        // The flags, the element type and the dimensions.
        let mut flags = good.clone();
        flags[7] = 2;
        assert_eq!(decode_binary(1007, &flags).unwrap_err().code, invalid);
        let mut element = good.clone();
        element[8..12].copy_from_slice(&oid::INT8.to_be_bytes());
        assert_eq!(
            decode_binary(1007, &element).unwrap_err().code,
            code::DATATYPE_MISMATCH
        );
        assert_eq!(
            decode_binary(1007, &header(-1, 0, oid::INT4))
                .unwrap_err()
                .code,
            invalid
        );
        // A lower bound other than 1 is refused rather than rebased.
        let mut bound = good.clone();
        bound[16..20].copy_from_slice(&0i32.to_be_bytes());
        assert_eq!(
            decode_binary(1007, &bound).unwrap_err().code,
            code::FEATURE_NOT_SUPPORTED
        );
        // An element length that is negative but not -1, or past the end.
        let mut length = good.clone();
        length[20..24].copy_from_slice(&(-2i32).to_be_bytes());
        assert_eq!(decode_binary(1007, &length).unwrap_err().code, invalid);
        let mut past = good.clone();
        past[20..24].copy_from_slice(&100i32.to_be_bytes());
        assert_eq!(decode_binary(1007, &past).unwrap_err().code, invalid);
    }

    #[test]
    fn timestamptz_text_without_an_offset_is_of_the_session_zone() {
        let new_york = chrono_tz::America::New_York;
        let instant = |text: &str| match decode_text(oid::TIMESTAMPTZ, text, &new_york).unwrap() {
            Value::Timestamptz(t) => t.to_rfc3339(),
            other => panic!("{other:?}"),
        };
        assert_eq!(instant("2026-07-01 12:00:00"), "2026-07-01T16:00:00+00:00");
        assert_eq!(
            instant("2026-07-01 12:00:00+02"),
            "2026-07-01T10:00:00+00:00"
        );
        assert_eq!(
            instant("2026-07-01 12:00:00 Europe/Paris"),
            "2026-07-01T10:00:00+00:00"
        );
        // A time that a change of clocks skips takes the offset before it; one that occurs
        // twice takes the offset after it.
        assert_eq!(instant("2018-03-11 02:30:00"), "2018-03-11T07:30:00+00:00");
        assert_eq!(instant("2018-11-04 01:30:00"), "2018-11-04T06:30:00+00:00");
        // PostgreSQL's own output reads back.
        assert_eq!(
            instant("2026-07-01 12:00:00-04"),
            "2026-07-01T16:00:00+00:00"
        );
        assert_eq!(
            decode_text(oid::DATE, "0001-12-31 BC", &utc()).unwrap(),
            Value::Date(NaiveDate::from_ymd_opt(0, 12, 31).unwrap())
        );
        assert_eq!(
            decode_text(oid::TIMESTAMP, "2026-01-01 24:00:00", &utc()).unwrap(),
            Value::Timestamp(
                NaiveDate::from_ymd_opt(2026, 1, 2)
                    .unwrap()
                    .and_hms_opt(0, 0, 0)
                    .unwrap()
            )
        );
    }

    #[test]
    fn text_and_binary_parameters_decode_to_the_same_value() {
        let binary = |micros: i64, days: i32, months: i32| {
            let mut b = Vec::new();
            b.extend(micros.to_be_bytes());
            b.extend(days.to_be_bytes());
            b.extend(months.to_be_bytes());
            decode_binary(oid::INTERVAL, &b).unwrap()
        };
        for (text, micros, days, months) in [
            ("1 day", 0, 1, 0),
            (
                "1 year 2 mons 3 days 04:00:05",
                4 * HOUR_MICROS + 5_000_000,
                3,
                14,
            ),
            ("1 day -00:00:01.5", -1_500_000, 1, 0),
            ("2500000:00:00.000001", 9_000_000_000_000_001, 0, 0),
            ("@ 2 hours ago", -2 * HOUR_MICROS, 0, 0),
            ("1.5 months", 0, 15, 1),
            ("1-2", 0, 0, 14),
            (
                "3 04:05:06",
                4 * HOUR_MICROS + 5 * MINUTE_MICROS + 6_000_000,
                3,
                0,
            ),
            (
                "P1Y2M3DT4H5M6.5S",
                4 * HOUR_MICROS + 5 * MINUTE_MICROS + 6_500_000,
                3,
                14,
            ),
            ("90", 90_000_000, 0, 0),
        ] {
            assert_eq!(
                decode_text(oid::INTERVAL, text, &utc()).unwrap(),
                binary(micros, days, months),
                "{text}"
            );
        }
        assert!(decode_text(oid::INTERVAL, "1 fortnight", &utc()).is_err());
        // An interval longer than Lakeserve's can hold fails rather than becoming NULL.
        let mut long = 10_000_000_000_000_000i64.to_be_bytes().to_vec();
        long.extend([0; 8]);
        for error in [
            decode_text(oid::INTERVAL, "2777777:46:40", &utc()).unwrap_err(),
            decode_text(oid::INTERVAL, "100000000 hours", &utc()).unwrap_err(),
            decode_binary(oid::INTERVAL, &long).unwrap_err(),
        ] {
            assert_eq!(error.code, INTERVAL_FIELD_OVERFLOW);
        }
        // A day and 24 hours stay apart.
        assert_ne!(
            decode_text(oid::INTERVAL, "1 day", &utc()).unwrap(),
            decode_text(oid::INTERVAL, "24 hours", &utc()).unwrap()
        );
        assert_eq!(
            render_literal(
                &decode_text(oid::INTERVAL, "1 day", &utc()).unwrap(),
                oid::INTERVAL
            ),
            "make_interval(0, 0, 0, 1, 0, 0, CAST('0.000000' AS DECIMAL(8,6)))"
        );
        for (months, days, micros) in [(14, -3, -90_500_001), (i32::MIN, 1, 9_000_000_000_000_001)]
        {
            let literal = render_literal(
                &Value::Interval {
                    months,
                    days,
                    micros,
                },
                oid::INTERVAL,
            );
            assert_eq!(
                rendered_interval(&literal),
                Some((months, days, micros)),
                "{literal}"
            );
        }
        assert_eq!(
            interval_text_epoch("1 day").unwrap(),
            "CAST('86400.000000' AS DOUBLE)"
        );
        assert_eq!(
            interval_text_epoch("1 year 1 mon -00:00:00.5").unwrap(),
            "CAST('34149599.500000' AS DOUBLE)"
        );
        assert!(decode_text(oid::INTERVAL, "9999999999 years", &utc()).is_err());
        // Every interval PostgreSQL writes reads back as itself.
        for value in [
            PgInterval {
                months: -14,
                days: -3,
                micros: -1,
            },
            PgInterval {
                months: 0,
                days: 0,
                micros: MAX_INTERVAL_MICROS,
            },
            PgInterval {
                months: 25,
                days: 1,
                micros: 1,
            },
        ] {
            let text = format_interval(value);
            assert_eq!(
                decode_text(oid::INTERVAL, &text, &utc()).unwrap(),
                Value::from(value),
                "{text}"
            );
        }
        // reg* types, which binary sends as OIDs.
        assert_eq!(
            decode_binary(oid::REGCLASS, &1259u32.to_be_bytes()).unwrap(),
            decode_text(oid::REGCLASS, "1259", &utc()).unwrap()
        );
    }

    #[test]
    fn unsupported_parameter_types_and_invalid_json_are_refused() {
        for oid in [oid::TIMETZ, 142, 2249, 999_999] {
            for binary in [false, true] {
                let error = decode_param(oid, binary, b"x", &utc()).unwrap_err();
                assert_eq!(error.code, code::FEATURE_NOT_SUPPORTED, "{oid}");
            }
        }
        assert_eq!(
            decode_param(oid::JSONB, true, b"\x01{\"a\":1}", &utc()).unwrap(),
            Value::Text("{\"a\":1}".into())
        );
        assert!(decode_param(oid::JSONB, true, b"\x02{\"a\":1}", &utc()).is_err());
        assert!(decode_param(oid::JSONB, true, b"\x01{nope", &utc()).is_err());
        assert!(decode_param(oid::JSON, true, b"{nope", &utc()).is_err());
        // A NUL, which PostgreSQL's text cannot hold, in either format.
        for binary in [false, true] {
            let error = decode_param(oid::TEXT, binary, b"a\0b", &utc()).unwrap_err();
            assert_eq!(error.code, CHARACTER_NOT_IN_REPERTOIRE);
        }
        assert_eq!(
            decode_param(oid::BYTEA, true, b"a\0b", &utc()).unwrap(),
            Value::Bytes(b"a\0b".to_vec())
        );
    }

    #[test]
    fn temporal_boundaries_are_the_same_in_both_formats() {
        // PostgreSQL's infinities are refused, never added to an epoch.
        for (oid, bytes) in [
            (oid::DATE, i32::MAX.to_be_bytes().to_vec()),
            (oid::DATE, i32::MIN.to_be_bytes().to_vec()),
            (oid::TIMESTAMP, i64::MAX.to_be_bytes().to_vec()),
            (oid::TIMESTAMPTZ, i64::MIN.to_be_bytes().to_vec()),
        ] {
            assert_eq!(
                decode_binary(oid, &bytes).unwrap_err().code,
                code::FEATURE_NOT_SUPPORTED
            );
        }
        for oid in [oid::DATE, oid::TIMESTAMP, oid::TIMESTAMPTZ] {
            let error = decode_text(oid, "infinity", &utc()).unwrap_err();
            assert_eq!(error.code, code::FEATURE_NOT_SUPPORTED);
        }
        // 24:00:00, which Lakeserve's times do not hold, is refused alike in both formats.
        let text = decode_text(oid::TIME, "24:00:00", &utc()).unwrap_err();
        let binary = decode_binary(oid::TIME, &DAY_MICROS.to_be_bytes()).unwrap_err();
        assert_eq!(text.code, code::FEATURE_NOT_SUPPORTED);
        assert_eq!(binary.code, code::FEATURE_NOT_SUPPORTED);
        // A date past chrono's years but in PostgreSQL's is written in both formats.
        let far: ArrayRef = Arc::new(Date32Array::from(vec![110_000_000]));
        assert_eq!(text_of_one(Arc::clone(&far)), "303139-10-10");
        assert_eq!(
            encode_one(far, true).unwrap(),
            (110_000_000 - PG_EPOCH_DAYS).to_be_bytes()
        );
        // A date before PostgreSQL's fails in both formats, without overflowing.
        for days in [i32::MIN, -2_440_589] {
            let early: ArrayRef = Arc::new(Date32Array::from(vec![days]));
            assert!(encode_one(Arc::clone(&early), false).is_err());
            assert!(encode_one(early, true).is_err());
        }
        let early: ArrayRef = Arc::new(TimestampMicrosecondArray::from(vec![i64::MIN]));
        assert!(encode_one(Arc::clone(&early), false).is_err());
        assert!(encode_one(early, true).is_err());
        let first: ArrayRef = Arc::new(Date32Array::from(vec![-2_440_588]));
        assert_eq!(text_of_one(first), "4714-11-24 BC");
        let late: ArrayRef = Arc::new(TimestampMicrosecondArray::from(vec![i64::MAX]));
        assert_eq!(text_of_one(late), "294247-01-10 04:00:54.775807");
    }

    #[test]
    fn large_durations_are_converted_exactly() {
        let seconds: ArrayRef =
            Arc::new(datafusion::arrow::array::DurationSecondArray::from(vec![
                10_000_000_000,
            ]));
        assert_eq!(text_of_one(Arc::clone(&seconds)), "2777777:46:40");
        let mut expected = 10_000_000_000_000_000i64.to_be_bytes().to_vec();
        expected.extend([0; 8]);
        assert_eq!(encode_one(seconds, true).unwrap(), expected);
        let overflow: ArrayRef =
            Arc::new(datafusion::arrow::array::DurationSecondArray::from(vec![
                i64::MAX,
            ]));
        assert!(encode_one(overflow, false).is_err());
        // A bound interval is written without floating point, its days apart from its time.
        assert_eq!(
            render_literal(
                &Value::Interval {
                    months: 0,
                    days: 2,
                    micros: 9_000_000_000_000_001
                },
                oid::INTERVAL
            ),
            "make_interval(0, 0, 0, 2, 2500000, 0, CAST('0.000001' AS DECIMAL(8,6)))"
        );
        assert_eq!(
            render_literal(
                &Value::Interval {
                    months: 1,
                    days: 0,
                    micros: -90_500_000
                },
                oid::INTERVAL
            ),
            "make_interval(0, 1, 0, 0, 0, -1, CAST('-30.500000' AS DECIMAL(8,6)))"
        );
    }

    #[test]
    fn a_failed_row_leaves_the_buffer_as_it_was() {
        let field: FieldRef = Arc::new(Field::new("c", DataType::Utf8, true));
        let good: ArrayRef = Arc::new(StringArray::from(vec!["ok", "ok"]));
        let bad: ArrayRef = Arc::new(StringArray::from(vec!["fine", "a\0b"]));
        let context = EncodeContext::default();
        let encoders = [
            ColumnEncoder::try_new(&field, &good, oid::TEXT, false, &context).unwrap(),
            ColumnEncoder::try_new(&field, &bad, oid::TEXT, false, &context).unwrap(),
        ];
        let mut out = BytesMut::from(&b"before"[..]);
        write_row(&encoders, 0, &mut out).unwrap();
        let written = out.len();
        let error = write_row(&encoders, 1, &mut out).unwrap_err();
        assert_eq!(error.code, CHARACTER_NOT_IN_REPERTOIRE);
        assert_eq!(out.len(), written);
        assert_eq!(&out[..6], b"before");
    }

    #[test]
    fn nested_values_are_written_as_json() {
        use datafusion::arrow::array::{Int32Builder, MapBuilder, StringBuilder as Strings};
        let mut map = MapBuilder::new(None, Int32Builder::new(), Int32Builder::new());
        map.keys().append_value(1);
        map.values().append_value(5);
        map.keys().append_value(2);
        map.values().append_null();
        map.append(true).unwrap();
        assert_eq!(
            text_of_one(Arc::new(map.finish())),
            r#"[{"key":1,"value":5},{"key":2,"value":null}]"#
        );
        let mut map = MapBuilder::new(None, Strings::new(), Int32Builder::new());
        map.keys().append_value("a\"b");
        map.values().append_value(1);
        map.append(true).unwrap();
        assert_eq!(text_of_one(Arc::new(map.finish())), r#"{"a\"b":1}"#);
    }

    #[test]
    fn decimal_type_modifiers_are_postgresql_s() {
        assert_eq!(
            pg_type_of_data_type(&DataType::Decimal128(3, -2)),
            (oid::NUMERIC, 198_658)
        );
        assert_eq!(type_sql_name(oid::NUMERIC, 198_658), "numeric(3,-2)");
        assert_eq!(numeric_typmod_parts(198_658), Some((3, -2)));
        let list = DataType::List(Arc::new(Field::new(
            "item",
            DataType::Decimal128(10, 2),
            true,
        )));
        assert_eq!(pg_type_of_data_type(&list), (1231, 655_366));
        assert_eq!(type_sql_name(1231, 655_366), "numeric(10,2)[]");
    }

    #[test]
    fn array_codecs_keep_postgresql_s_distinctions() {
        assert_eq!(
            decode_text(1009, r"{\NULL, a\ ,NULL}", &utc()).unwrap(),
            Value::Array(
                vec![
                    Value::Text("NULL".into()),
                    Value::Text("a ".into()),
                    Value::Null
                ],
                25
            )
        );
        assert!(decode_text(1009, "{a,,b}", &utc()).is_err());
        let empty: ArrayRef = Arc::new(datafusion::arrow::array::ListArray::from_iter_primitive::<
            datafusion::arrow::datatypes::Int32Type,
            _,
            _,
        >(vec![Some(Vec::<Option<i32>>::new())]));
        let mut expected = vec![0, 0, 0, 0, 0, 0, 0, 0];
        expected.extend(oid::INT4.to_be_bytes());
        assert_eq!(encode_one(Arc::clone(&empty), true).unwrap(), expected);
        assert_eq!(text_of_one(empty), "{}");
    }

    #[test]
    fn a_slice_of_a_list_converts_only_its_elements() {
        let lists: ArrayRef = Arc::new(datafusion::arrow::array::ListArray::from_iter_primitive::<
            datafusion::arrow::datatypes::Int32Type,
            _,
            _,
        >(
            (0..1000).map(|i| Some(vec![Some(i), Some(i + 1)]))
        ));
        let row = lists.slice(500, 1);
        let field: FieldRef = Arc::new(Field::new("c", row.data_type().clone(), true));
        let encoder =
            ColumnEncoder::try_new(&field, &row, 1007, false, &EncodeContext::default()).unwrap();
        let Values::List { values, .. } = &encoder.values else {
            panic!("not a list");
        };
        let Values::Int32(elements) = &values.values else {
            panic!("not integers");
        };
        assert_eq!(elements.len(), 2);
        let mut out = BytesMut::new();
        encoder.write(0, &mut out).unwrap();
        assert_eq!(&out[..], b"{500,501}");
    }
}
