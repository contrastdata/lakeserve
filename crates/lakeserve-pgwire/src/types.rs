//! PostgreSQL's types: which one each Arrow type is sent as, and their text and binary forms,
//! both of results and of parameters.

use std::fmt::Write as _;
use std::sync::Arc;

use bytes::{BufMut, BytesMut};
use chrono::{DateTime, Datelike, NaiveDate, NaiveDateTime, NaiveTime, Offset, TimeZone, Timelike};
use chrono_tz::Tz;
use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BinaryArray, BooleanArray, Date32Array, FixedSizeBinaryArray,
    Float32Array, Float64Array, GenericListArray, Int16Array, Int32Array, Int64Array,
    IntervalMonthDayNanoArray, OffsetSizeTrait, StringArray, StringBuilder, Time64MicrosecondArray,
    TimestampMicrosecondArray, UInt32Array,
};
use datafusion::arrow::compute::{CastOptions, cast_with_options};
use datafusion::arrow::datatypes::{
    DataType, Field, FieldRef, IntervalMonthDayNano, IntervalUnit, TimeUnit,
};
use datafusion::arrow::json::writer::{
    Encoder, EncoderFactory, EncoderOptions, NullableEncoder, make_encoder,
};
use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};
use lakeserve_common_datafusion::variant::is_variant_storage_field;

use crate::error::{PgError, code};

/// The OIDs of the built-in types the endpoint uses.
pub(crate) mod oid {
    pub const BOOL: u32 = 16;
    pub const BYTEA: u32 = 17;
    pub const CHAR: u32 = 18;
    pub const INT8: u32 = 20;
    pub const INT2: u32 = 21;
    pub const INT4: u32 = 23;
    pub const REGPROC: u32 = 24;
    pub const TEXT: u32 = 25;
    pub const OID: u32 = 26;
    pub const JSON: u32 = 114;
    pub const FLOAT4: u32 = 700;
    pub const FLOAT8: u32 = 701;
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
        oid::NUMERIC if modifier >= 4 => {
            let m = modifier - 4;
            return format!("numeric({},{})", m >> 16, m & 0xffff);
        }
        oid => match type_info(oid) {
            Some(info) if info.element != 0 => {
                return format!("{}[]", type_sql_name(info.element, -1));
            }
            Some(info) => info.name,
            None => "unknown",
        },
    };
    base.to_string()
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
        | DataType::Decimal256(p, s) => {
            let scale = (*s).max(0) as i32;
            (oid::NUMERIC, ((i32::from(*p) << 16) | scale) + 4)
        }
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
        | DataType::LargeListView(element) => match array_type_of(element) {
            Some(array) => (array, -1),
            None => (oid::JSON, -1),
        },
        DataType::Struct(_) | DataType::Map(_, _) | DataType::Union(_, _) => (oid::JSON, -1),
        DataType::Null => (oid::TEXT, -1),
        _ => (oid::TEXT, -1),
    }
}

/// The array type of a list of `element`, if PostgreSQL has one; lists of lists, structs and
/// maps are sent as JSON.
fn array_type_of(element: &Field) -> Option<u32> {
    let (element, _) = pg_type_of(element);
    let info = type_info(element)?;
    (info.element == 0 && info.array != 0 && element != oid::JSON && element != oid::JSONB)
        .then_some(info.array)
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
        oid::INTERVAL => "INTERVAL DAY TO SECOND".into(),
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

/// Days from 1970-01-01 to PostgreSQL's epoch, 2000-01-01.
const PG_EPOCH_DAYS: i32 = 10_957;
/// Microseconds from 1970-01-01 to 2000-01-01.
const PG_EPOCH_MICROS: i64 = 946_684_800_000_000;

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
    Interval(IntervalMonthDayNanoArray),
    Uuid(FixedSizeBinaryArray),
    List {
        offsets: Vec<usize>,
        nulls: Option<datafusion::arrow::buffer::NullBuffer>,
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
    /// in the binary format if `binary`.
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
                oid::INTERVAL => Values::Interval(
                    cast(&array, &DataType::Interval(IntervalUnit::MonthDayNano))?
                        .as_primitive()
                        .clone(),
                ),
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

    /// Writes the value of `row`, which is not null, to `out`.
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
            Values::Text(a, _) => out.put_slice(a.value(row).as_bytes()),
            Values::Bytes(a) => {
                out.put_slice(b"\\x");
                for b in a.value(row) {
                    let _ = write!(Hex(out), "{b:02x}");
                }
            }
            Values::Date(a) => out.put_slice(format_date(a.value(row))?.as_bytes()),
            Values::Time(a) => out.put_slice(format_time(a.value(row)).as_bytes()),
            Values::Timestamp(a, tz) => {
                out.put_slice(format_timestamp(a.value(row), tz.as_ref())?.as_bytes())
            }
            Values::Interval(a) => out.put_slice(format_interval(a.value(row)).as_bytes()),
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
                TextKind::Text | TextKind::Json => out.put_slice(a.value(row).as_bytes()),
                TextKind::Jsonb => {
                    out.put_u8(1);
                    out.put_slice(a.value(row).as_bytes());
                }
                TextKind::Numeric => numeric_to_binary(a.value(row), out)?,
            },
            Values::Bytes(a) => out.put_slice(a.value(row)),
            Values::Date(a) => out.put_i32(a.value(row) - PG_EPOCH_DAYS),
            Values::Time(a) => out.put_i64(a.value(row)),
            Values::Timestamp(a, _) => out.put_i64(a.value(row) - PG_EPOCH_MICROS),
            Values::Interval(a) => {
                let v = a.value(row);
                out.put_i64(v.nanoseconds / 1000);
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
                out.put_i32(1);
                out.put_i32(i32::from(has_null));
                out.put_u32(*element);
                out.put_i32((end - start) as i32);
                out.put_i32(1);
                for i in start..end {
                    if values.is_null(i) {
                        out.put_i32(-1);
                    } else {
                        let at = out.len();
                        out.put_i32(0);
                        values.write_binary(i, out)?;
                        let len = (out.len() - at - 4) as i32;
                        out[at..at + 4].copy_from_slice(&len.to_be_bytes());
                    }
                }
            }
        }
        Ok(())
    }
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

/// The values of a list column, whose elements are of type `element`.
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
        let offsets = list
            .value_offsets()
            .iter()
            .map(|o| o.as_usize())
            .collect::<Vec<_>>();
        Ok(Values::List {
            offsets,
            nulls: list.nulls().cloned(),
            element,
            values: Box::new(ColumnEncoder::try_new(
                field,
                list.values(),
                element,
                binary,
                context,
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

/// Encodes Lakeserve's variant columns, wherever they are nested, as their JSON.
#[derive(Debug)]
struct VariantAsJson;

struct OwnedJson(StringArray);

impl Encoder for OwnedJson {
    fn encode(&mut self, idx: usize, out: &mut Vec<u8>) {
        out.extend_from_slice(self.0.value(idx).as_bytes());
    }
}

impl EncoderFactory for VariantAsJson {
    fn make_default_encoder<'a>(
        &self,
        field: &'a FieldRef,
        array: &'a dyn Array,
        _options: &'a EncoderOptions,
    ) -> Result<Option<NullableEncoder<'a>>, datafusion::arrow::error::ArrowError> {
        if !is_variant_storage_field(field) {
            return Ok(None);
        }
        let json = variant_json(array)?;
        let nulls = json.nulls().cloned();
        Ok(Some(NullableEncoder::new(Box::new(OwnedJson(json)), nulls)))
    }
}

/// The JSON of each value of a variant column.
fn variant_json(array: &dyn Array) -> Result<StringArray, datafusion::arrow::error::ArrowError> {
    use parquet_variant_json::VariantToJson;
    let variant = parquet_variant_compute::VariantArray::try_new(array)?;
    let mut json = StringBuilder::new();
    for i in 0..variant.len() {
        if variant.is_null(i) {
            json.append_null();
        } else {
            json.append_value(variant.value(i).to_json_string()?);
        }
    }
    Ok(json.finish())
}

/// Each value of `array`, a column of `field`, as JSON text.
fn json_strings(field: &FieldRef, array: &ArrayRef) -> Result<StringArray, PgError> {
    if is_variant_storage_field(field) {
        return Ok(variant_json(array.as_ref())?);
    }
    let options = EncoderOptions::default()
        .with_explicit_nulls(true)
        .with_encoder_factory(Arc::new(VariantAsJson));
    let mut encoder = make_encoder(field, array.as_ref(), &options)?;
    let mut builder = StringBuilder::with_capacity(array.len(), array.len() * 16);
    let mut buf = Vec::new();
    for row in 0..array.len() {
        if array.is_null(row) {
            builder.append_null();
        } else {
            buf.clear();
            encoder.encode(row, &mut buf);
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

fn bc_year(year: i32) -> (i32, bool) {
    if year <= 0 {
        (1 - year, true)
    } else {
        (year, false)
    }
}

fn format_date(days: i32) -> Result<String, PgError> {
    let date = NaiveDate::from_num_days_from_ce_opt(days + 719_163)
        .ok_or_else(|| PgError::new(code::DATETIME_FIELD_OVERFLOW, "date out of range"))?;
    let (year, bc) = bc_year(date.year());
    Ok(format!(
        "{year:04}-{:02}-{:02}{}",
        date.month(),
        date.day(),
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

fn format_timestamp(micros: i64, tz: Option<&Tz>) -> Result<String, PgError> {
    let utc = DateTime::from_timestamp_micros(micros)
        .ok_or_else(|| PgError::new(code::DATETIME_FIELD_OVERFLOW, "timestamp out of range"))?;
    let (local, offset): (NaiveDateTime, Option<i32>) = match tz {
        None => (utc.naive_utc(), None),
        Some(tz) => {
            let local = tz.from_utc_datetime(&utc.naive_utc());
            (
                local.naive_local(),
                Some(local.offset().fix().local_minus_utc()),
            )
        }
    };
    let (year, bc) = bc_year(local.year());
    let mut text = format!(
        "{year:04}-{:02}-{:02} {:02}:{:02}:{:02}{}",
        local.month(),
        local.day(),
        local.hour(),
        local.minute(),
        local.second(),
        fraction(local.nanosecond() / 1000)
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
pub(crate) fn format_interval(value: IntervalMonthDayNano) -> String {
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
    let micros = value.nanoseconds / 1000;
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

/// Writes the numeric of text `text` in PostgreSQL's binary form: base-10000 digits with a
/// weight, a sign and a display scale.
pub(crate) fn numeric_to_binary(text: &str, out: &mut BytesMut) -> Result<(), PgError> {
    let invalid = || {
        PgError::new(
            code::INVALID_TEXT_REPRESENTATION,
            format!("invalid input syntax for type numeric: \"{text}\""),
        )
    };
    let trimmed = text.trim();
    if trimmed.eq_ignore_ascii_case("nan") {
        out.put_i16(0);
        out.put_i16(0);
        out.put_u16(0xC000);
        out.put_u16(0);
        return Ok(());
    }
    let (negative, unsigned) = match trimmed.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, trimmed.strip_prefix('+').unwrap_or(trimmed)),
    };
    let (mantissa, exponent) = match unsigned.find(['e', 'E']) {
        Some(i) => (
            &unsigned[..i],
            unsigned[i + 1..].parse::<i32>().map_err(|_| invalid())?,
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
    // The digits, and how many of them are before the point.
    let mut digits: Vec<u8> = int_part
        .bytes()
        .chain(frac_part.bytes())
        .map(|b| b - b'0')
        .collect();
    let mut point = int_part.len() as i32 + exponent;
    let scale = (frac_part.len() as i32 - exponent).max(0) as u16;
    // Pad so that the point falls on a group of four digits.
    while point < 0 {
        digits.insert(0, 0);
        point += 1;
    }
    let lead = (4 - point.rem_euclid(4)) % 4;
    for _ in 0..lead {
        digits.insert(0, 0);
    }
    point += lead;
    while (digits.len() as i32) < point || !digits.len().is_multiple_of(4) {
        digits.push(0);
    }
    let mut groups: Vec<i16> = digits
        .chunks(4)
        .map(|c| c.iter().fold(0i16, |acc, &d| acc * 10 + i16::from(d)))
        .collect();
    let mut weight = point / 4 - 1;
    while groups.first() == Some(&0) {
        groups.remove(0);
        weight -= 1;
    }
    while groups.last() == Some(&0) {
        groups.pop();
    }
    if groups.is_empty() {
        weight = 0;
    }
    out.put_i16(groups.len() as i16);
    out.put_i16(weight as i16);
    out.put_u16(if negative && !groups.is_empty() {
        0x4000
    } else {
        0
    });
    out.put_u16(scale);
    for group in groups {
        out.put_i16(group);
    }
    Ok(())
}

/// The text of a numeric in PostgreSQL's binary form.
pub(crate) fn numeric_from_binary(bytes: &[u8]) -> Result<String, PgError> {
    let invalid = || PgError::new(code::INVALID_PARAMETER_VALUE, "invalid binary numeric");
    if bytes.len() < 8 {
        return Err(invalid());
    }
    let read = |i: usize| i16::from_be_bytes([bytes[i], bytes[i + 1]]);
    let count = read(0).max(0) as usize;
    let weight = i32::from(read(2));
    let sign = read(4) as u16;
    let scale = read(6).max(0) as usize;
    if sign == 0xC000 {
        return Ok("NaN".into());
    }
    if bytes.len() < 8 + 2 * count {
        return Err(invalid());
    }
    let groups: Vec<i16> = (0..count).map(|i| read(8 + 2 * i)).collect();
    let mut int_part = String::new();
    let mut frac_part = String::new();
    for (i, group) in groups.iter().enumerate() {
        let position = weight - i as i32;
        let text = format!("{group:04}");
        if position >= 0 {
            int_part.push_str(&text);
        } else {
            frac_part.push_str(&text);
        }
    }
    // Groups missing between the last digit and the point, or after the point.
    if weight >= count as i32 {
        for _ in 0..(weight - count as i32 + 1) {
            int_part.push_str("0000");
        }
    }
    if weight < -1 {
        frac_part = "0000".repeat((-weight - 1) as usize) + &frac_part;
    }
    let int_part = int_part.trim_start_matches('0');
    frac_part.truncate(scale);
    while frac_part.len() < scale {
        frac_part.push('0');
    }
    let mut text = String::new();
    if sign == 0x4000 {
        text.push('-');
    }
    text.push_str(if int_part.is_empty() { "0" } else { int_part });
    if scale > 0 {
        text.push('.');
        text.push_str(&frac_part);
    }
    Ok(text)
}

/// A parameter's value, decoded from what the client bound.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Value {
    Null,
    Bool(bool),
    Int(i64, u32),
    Float(f64, u32),
    Numeric(String),
    Text(String),
    Bytes(Vec<u8>),
    Date(NaiveDate),
    Time(NaiveTime),
    Timestamp(NaiveDateTime),
    Timestamptz(DateTime<chrono::Utc>),
    Interval { months: i32, days: i32, micros: i64 },
    Array(Vec<Value>, u32),
}

fn invalid_input(type_name: &str, text: &str) -> PgError {
    PgError::new(
        code::INVALID_TEXT_REPRESENTATION,
        format!("invalid input syntax for type {type_name}: \"{text}\""),
    )
}

fn invalid_binary(type_name: &str) -> PgError {
    PgError::new(
        code::INVALID_PARAMETER_VALUE,
        format!("incorrect binary data format in a parameter of type {type_name}"),
    )
}

fn be<const N: usize>(bytes: &[u8], type_name: &str) -> Result<[u8; N], PgError> {
    bytes.try_into().map_err(|_| invalid_binary(type_name))
}

/// The value of a parameter of type `oid`, given in the binary format if `binary`.
pub(crate) fn decode_param(oid: u32, binary: bool, bytes: &[u8]) -> Result<Value, PgError> {
    if binary {
        decode_binary(oid, bytes)
    } else {
        let text = std::str::from_utf8(bytes).map_err(|_| {
            PgError::new(
                code::INVALID_TEXT_REPRESENTATION,
                "a parameter is not UTF-8",
            )
        })?;
        decode_text(oid, text)
    }
}

fn decode_binary(oid: u32, bytes: &[u8]) -> Result<Value, PgError> {
    let name = type_info(oid).map_or("unknown", |t| t.name);
    Ok(match oid {
        oid::BOOL => Value::Bool(be::<1>(bytes, name)?[0] != 0),
        oid::INT2 => Value::Int(i64::from(i16::from_be_bytes(be(bytes, name)?)), oid),
        oid::INT4 => Value::Int(i64::from(i32::from_be_bytes(be(bytes, name)?)), oid),
        oid::OID => Value::Int(i64::from(u32::from_be_bytes(be(bytes, name)?)), oid::INT8),
        oid::INT8 => Value::Int(i64::from_be_bytes(be(bytes, name)?), oid),
        oid::FLOAT4 => Value::Float(f64::from(f32::from_be_bytes(be(bytes, name)?)), oid),
        oid::FLOAT8 => Value::Float(f64::from_be_bytes(be(bytes, name)?), oid),
        oid::NUMERIC => Value::Numeric(numeric_from_binary(bytes)?),
        oid::BYTEA => Value::Bytes(bytes.to_vec()),
        oid::DATE => {
            let days = i32::from_be_bytes(be(bytes, name)?);
            Value::Date(
                NaiveDate::from_num_days_from_ce_opt(days + PG_EPOCH_DAYS + 719_163).ok_or_else(
                    || PgError::new(code::DATETIME_FIELD_OVERFLOW, "date out of range"),
                )?,
            )
        }
        oid::TIME => {
            let micros = i64::from_be_bytes(be(bytes, name)?);
            Value::Time(
                NaiveTime::from_num_seconds_from_midnight_opt(
                    (micros / 1_000_000) as u32,
                    ((micros % 1_000_000) * 1000) as u32,
                )
                .ok_or_else(|| invalid_binary(name))?,
            )
        }
        oid::TIMESTAMP | oid::TIMESTAMPTZ => {
            let micros = i64::from_be_bytes(be(bytes, name)?) + PG_EPOCH_MICROS;
            let utc = DateTime::from_timestamp_micros(micros).ok_or_else(|| {
                PgError::new(code::DATETIME_FIELD_OVERFLOW, "timestamp out of range")
            })?;
            if oid == oid::TIMESTAMP {
                Value::Timestamp(utc.naive_utc())
            } else {
                Value::Timestamptz(utc)
            }
        }
        oid::INTERVAL => {
            let b: [u8; 16] = be(bytes, name)?;
            Value::Interval {
                micros: i64::from_be_bytes([b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7]]),
                days: i32::from_be_bytes([b[8], b[9], b[10], b[11]]),
                months: i32::from_be_bytes([b[12], b[13], b[14], b[15]]),
            }
        }
        oid::UUID => Value::Text(
            uuid::Uuid::from_slice(bytes)
                .map_err(|_| invalid_binary(name))?
                .hyphenated()
                .to_string(),
        ),
        oid::JSONB => {
            let text = bytes.get(1..).ok_or_else(|| invalid_binary(name))?;
            Value::Text(String::from_utf8(text.to_vec()).map_err(|_| invalid_binary(name))?)
        }
        oid => match type_info(oid) {
            Some(info) if info.element != 0 => decode_binary_array(info.element, bytes)?,
            _ => Value::Text(String::from_utf8(bytes.to_vec()).map_err(|_| invalid_binary(name))?),
        },
    })
}

fn decode_binary_array(element: u32, bytes: &[u8]) -> Result<Value, PgError> {
    let invalid = || invalid_binary("array");
    let read = |at: usize| -> Result<i32, PgError> {
        bytes
            .get(at..at + 4)
            .map(|b| i32::from_be_bytes([b[0], b[1], b[2], b[3]]))
            .ok_or_else(invalid)
    };
    let dimensions = read(0)?;
    if dimensions == 0 {
        return Ok(Value::Array(vec![], element));
    }
    if dimensions != 1 {
        return Err(PgError::unsupported(
            "array parameters of more than one dimension are not supported",
        ));
    }
    let count = read(12)?.max(0) as usize;
    let mut at = 20;
    let mut values = Vec::with_capacity(count);
    for _ in 0..count {
        let len = read(at)?;
        at += 4;
        if len < 0 {
            values.push(Value::Null);
        } else {
            let len = len as usize;
            let value = bytes.get(at..at + len).ok_or_else(invalid)?;
            values.push(decode_binary(element, value)?);
            at += len;
        }
    }
    Ok(Value::Array(values, element))
}

/// The value of a parameter of type `oid` given as text.
pub(crate) fn decode_text(oid: u32, text: &str) -> Result<Value, PgError> {
    let name = type_info(oid).map_or("unknown", |t| t.name);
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
        oid::FLOAT4 | oid::FLOAT8 => {
            let value = match trimmed.to_ascii_lowercase().as_str() {
                "nan" => f64::NAN,
                "infinity" | "inf" | "+infinity" => f64::INFINITY,
                "-infinity" | "-inf" => f64::NEG_INFINITY,
                _ => trimmed.parse().map_err(|_| invalid_input(name, text))?,
            };
            Value::Float(value, oid)
        }
        oid::NUMERIC => {
            // Validated by writing it in the binary form.
            numeric_to_binary(trimmed, &mut BytesMut::new())?;
            Value::Numeric(trimmed.to_string())
        }
        oid::BYTEA => Value::Bytes(decode_bytea_text(text)?),
        oid::DATE => Value::Date(parse_date(trimmed).ok_or_else(|| invalid_input("date", text))?),
        oid::TIME => Value::Time(
            NaiveTime::parse_from_str(trimmed, "%H:%M:%S%.f")
                .or_else(|_| NaiveTime::parse_from_str(trimmed, "%H:%M"))
                .map_err(|_| invalid_input("time", text))?,
        ),
        oid::TIMESTAMP => Value::Timestamp(
            parse_timestamp(trimmed).ok_or_else(|| invalid_input("timestamp", text))?,
        ),
        oid::TIMESTAMPTZ => Value::Timestamptz(
            parse_timestamptz(trimmed)
                .ok_or_else(|| invalid_input("timestamp with time zone", text))?,
        ),
        oid::UUID => Value::Text(
            uuid::Uuid::parse_str(trimmed)
                .map_err(|_| invalid_input("uuid", text))?
                .hyphenated()
                .to_string(),
        ),
        oid::JSON | oid::JSONB => {
            serde_json::from_str::<serde_json::Value>(text)
                .map_err(|_| invalid_input("json", text))?;
            Value::Text(text.to_string())
        }
        oid => match type_info(oid) {
            Some(info) if info.element != 0 => Value::Array(
                parse_array_text(text)?
                    .into_iter()
                    .map(|element| match element {
                        None => Ok(Value::Null),
                        Some(element) => decode_text(info.element, &element),
                    })
                    .collect::<Result<_, _>>()?,
                info.element,
            ),
            _ => Value::Text(text.to_string()),
        },
    })
}

fn decode_bytea_text(text: &str) -> Result<Vec<u8>, PgError> {
    if let Some(hex) = text.strip_prefix("\\x") {
        let hex: Vec<u8> = hex.bytes().filter(|b| !b.is_ascii_whitespace()).collect();
        if !hex.len().is_multiple_of(2) {
            return Err(invalid_input("bytea", text));
        }
        return hex
            .chunks(2)
            .map(|pair| {
                std::str::from_utf8(pair)
                    .ok()
                    .and_then(|pair| u8::from_str_radix(pair, 16).ok())
                    .ok_or_else(|| invalid_input("bytea", text))
            })
            .collect();
    }
    // The escape form: `\\` and `\ooo`.
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'\\' {
            if bytes.get(i + 1) == Some(&b'\\') {
                out.push(b'\\');
                i += 2;
            } else {
                let octal = bytes
                    .get(i + 1..i + 4)
                    .and_then(|o| std::str::from_utf8(o).ok())
                    .and_then(|o| u8::from_str_radix(o, 8).ok())
                    .ok_or_else(|| invalid_input("bytea", text))?;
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

fn parse_date(text: &str) -> Option<NaiveDate> {
    NaiveDate::parse_from_str(text, "%Y-%m-%d").ok()
}

fn parse_timestamp(text: &str) -> Option<NaiveDateTime> {
    [
        "%Y-%m-%d %H:%M:%S%.f",
        "%Y-%m-%dT%H:%M:%S%.f",
        "%Y-%m-%d %H:%M",
        "%Y-%m-%dT%H:%M",
    ]
    .iter()
    .find_map(|format| NaiveDateTime::parse_from_str(text, format).ok())
    .or_else(|| parse_date(text).and_then(|date| date.and_hms_opt(0, 0, 0)))
}

/// A `timestamptz` as text: with an offset such as `+05`, `+05:30` or `Z`, or without one, in
/// UTC.
fn parse_timestamptz(text: &str) -> Option<DateTime<chrono::Utc>> {
    let text = text.trim();
    if let Ok(t) = DateTime::parse_from_rfc3339(text) {
        return Some(t.to_utc());
    }
    let normalized = text.replace('T', " ");
    // An offset of hours alone, as PostgreSQL writes `+00`.
    let with_minutes = match normalized.rfind(['+', '-']) {
        Some(i) if i > 10 && normalized[i + 1..].len() == 2 => format!("{normalized}:00"),
        _ => normalized.clone(),
    };
    for format in [
        "%Y-%m-%d %H:%M:%S%.f%:z",
        "%Y-%m-%d %H:%M:%S%.f %:z",
        "%Y-%m-%d %H:%M%:z",
    ] {
        if let Ok(t) = DateTime::parse_from_str(&with_minutes, format) {
            return Some(t.to_utc());
        }
    }
    let without_utc = normalized
        .strip_suffix(" UTC")
        .or_else(|| normalized.strip_suffix('Z'))
        .unwrap_or(&normalized);
    parse_timestamp(without_utc).map(|t| t.and_utc())
}

/// The elements of a one-dimensional array's text, `{a,"b c",NULL}`.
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
        while chars.peek().is_some_and(|c| c.is_whitespace()) {
            chars.next();
        }
        let mut element = String::new();
        let quoted = chars.peek() == Some(&'"');
        if quoted {
            chars.next();
            loop {
                match chars.next() {
                    Some('\\') => element.extend(chars.next()),
                    Some('"') => break,
                    Some(c) => element.push(c),
                    None => return Err(invalid()),
                }
            }
        } else {
            while let Some(&c) = chars.peek() {
                if c == ',' {
                    break;
                }
                if c == '{' {
                    return Err(PgError::unsupported(
                        "array parameters of more than one dimension are not supported",
                    ));
                }
                if c == '\\' {
                    chars.next();
                    element.extend(chars.next());
                    continue;
                }
                element.push(c);
                chars.next();
            }
            element = element.trim().to_string();
        }
        elements.push(if !quoted && element.eq_ignore_ascii_case("null") {
            None
        } else {
            Some(element)
        });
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
            if text.eq_ignore_ascii_case("nan") {
                "CAST('NaN' AS DOUBLE)".into()
            } else {
                // The text was validated as digits, a point, a sign and an exponent.
                let (precision, scale) = numeric_precision(text);
                format!("CAST('{text}' AS DECIMAL({precision},{scale}))")
            }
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
            let seconds = *micros as f64 / 1e6;
            if *months == 0 {
                format!(
                    "(INTERVAL '{days}' DAY + make_dt_interval(0, 0, 0, CAST('{seconds:e}' AS DECIMAL(18,6))))"
                )
            } else {
                format!(
                    "make_interval(0, {months}, 0, {days}, 0, 0, CAST('{seconds:e}' AS DECIMAL(18,6)))"
                )
            }
        }
        Value::Array(values, element) => {
            if values.is_empty() {
                format!(
                    "CAST(array() AS {})",
                    spark_type_of(type_info(*element).map_or(oid::TEXT_ARRAY, |t| t.array))
                )
            } else {
                let elements = values
                    .iter()
                    .map(|v| render_literal(v, *element))
                    .collect::<Vec<_>>();
                format!("array({})", elements.join(", "))
            }
        }
    }
}

/// The precision and scale of a validated numeric literal, for its decimal type.
fn numeric_precision(text: &str) -> (usize, usize) {
    let mut bytes = BytesMut::new();
    if numeric_to_binary(text, &mut bytes).is_err() || bytes.len() < 8 {
        return (38, 10);
    }
    let scale = u16::from_be_bytes([bytes[6], bytes[7]]) as usize;
    let unsigned = text.trim_start_matches(['-', '+']);
    let integer_digits = unsigned
        .split(['.', 'e', 'E'])
        .next()
        .map_or(1, |i| i.trim_start_matches('0').len().max(1));
    let precision = (integer_digits + scale).clamp(1, 38);
    (precision, scale.min(precision))
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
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
            decode_text(oid::INT4, " 42 ").unwrap(),
            Value::Int(42, oid::INT4)
        );
        assert!(decode_text(oid::INT2, "70000").is_err());
        assert!(decode_text(oid::INT8, "1 OR 1=1").is_err());
        assert_eq!(
            decode_binary(oid::INT8, &7i64.to_be_bytes()).unwrap(),
            Value::Int(7, oid::INT8)
        );
        assert_eq!(
            decode_text(oid::TIMESTAMPTZ, "2026-01-01 05:00:00+05").unwrap(),
            Value::Timestamptz(DateTime::from_timestamp(1_767_225_600, 0).unwrap())
        );
        assert_eq!(
            decode_text(1007, "{1,NULL, 3}").unwrap(),
            Value::Array(vec![Value::Int(1, 23), Value::Null, Value::Int(3, 23)], 23)
        );
        assert_eq!(
            decode_text(1009, r#"{"a,b","c\"d",NULL,"NULL"}"#).unwrap(),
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
            decode_text(oid::BYTEA, "\\x0aff").unwrap(),
            Value::Bytes(vec![10, 255])
        );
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
}
