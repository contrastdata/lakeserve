//! Types as text, as Spark's `toDDL` and `DataType.sql` write them.

use std::borrow::Cow;

use crate::error_condition::quoted_name;
use crate::spec::{
    DataType, Field, Fields, IntervalFieldType, IntervalUnit, SPARK_METADATA_JSON_KEY, TimeUnit,
    TimestampType, Utf8Type,
};

impl DataType {
    /// The columns of a struct as they are written in a `CREATE TABLE`, and any other type as in
    /// [`Self::sql`].
    pub fn to_ddl(&self) -> String {
        match self {
            DataType::Struct { fields } => columns(fields, " ", ","),
            other => other.sql().into_owned(),
        }
    }

    /// The name of the type in SQL.
    pub fn sql(&self) -> Cow<'static, str> {
        Cow::Borrowed(match self {
            DataType::Null => "VOID",
            DataType::Boolean => "BOOLEAN",
            DataType::Int8 | DataType::UInt8 => "TINYINT",
            DataType::Int16 | DataType::UInt16 => "SMALLINT",
            DataType::Int32 | DataType::UInt32 => "INT",
            DataType::Int64 | DataType::UInt64 => "BIGINT",
            DataType::Float16 | DataType::Float32 => "FLOAT",
            DataType::Float64 => "DOUBLE",
            DataType::Timestamp {
                timestamp_type: TimestampType::WithoutTimeZone,
                ..
            } => "TIMESTAMP_NTZ",
            DataType::Timestamp { .. } => "TIMESTAMP",
            DataType::Date32 | DataType::Date64 => "DATE",
            DataType::Time32 { time_unit } | DataType::Time64 { time_unit } => match time_unit {
                TimeUnit::Second => "TIME(0)",
                TimeUnit::Millisecond => "TIME(3)",
                TimeUnit::Microsecond => "TIME(6)",
                TimeUnit::Nanosecond => "TIME(9)",
            },
            DataType::Duration { .. } => "INTERVAL DAY TO SECOND",
            DataType::Interval {
                interval_unit,
                start_field,
                end_field,
            } => return interval(*interval_unit, *start_field, *end_field),
            DataType::Binary
            | DataType::FixedSizeBinary { .. }
            | DataType::LargeBinary
            | DataType::BinaryView
            | DataType::ConfiguredBinary => "BINARY",
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => "STRING",
            DataType::ConfiguredUtf8 { utf8_type } => match utf8_type {
                Utf8Type::Configured => "STRING",
                Utf8Type::Char { length } => return format!("CHAR({length})").into(),
                Utf8Type::VarChar { length } => return format!("VARCHAR({length})").into(),
            },
            DataType::List { data_type, .. }
            | DataType::FixedSizeList { data_type, .. }
            | DataType::LargeList { data_type, .. } => {
                return format!("ARRAY<{}>", data_type.sql()).into();
            }
            DataType::Struct { fields } => {
                return format!("STRUCT<{}>", columns(fields, ": ", ", ")).into();
            }
            DataType::Union { .. } => "UNION",
            DataType::Dictionary { value_type, .. } => return value_type.sql(),
            DataType::Decimal128 { precision, scale }
            | DataType::Decimal256 { precision, scale } => {
                return format!("DECIMAL({precision},{scale})").into();
            }
            DataType::Map {
                key_type,
                value_type,
                ..
            } => return format!("MAP<{}, {}>", key_type.sql(), value_type.sql()).into(),
            DataType::Geometry { srid } => return spatial("GEOMETRY", *srid),
            DataType::Geography { srid, .. } => return spatial("GEOGRAPHY", *srid),
            DataType::UserDefined {
                jvm_class: None,
                python_class: Some(_),
                ..
            } => "PYTHONUSERDEFINED",
            DataType::UserDefined { .. } => "USERDEFINED",
            DataType::Variant => "VARIANT",
        })
    }
}

impl Field {
    /// The comment that the metadata of the field has.
    pub fn comment(&self) -> Option<String> {
        let value = |key| self.metadata.iter().find(|(name, _)| name == key);
        if let Some((_, comment)) = value("comment") {
            return Some(comment.clone());
        }
        let (_, metadata) = value(SPARK_METADATA_JSON_KEY)?;
        let metadata = serde_json::from_str::<serde_json::Value>(metadata).ok()?;
        metadata.get("comment")?.as_str().map(str::to_string)
    }
}

fn columns(fields: &Fields, before_type: &str, separator: &str) -> String {
    let column = |field: &Field| {
        let comment = field.comment().map(|comment| {
            let comment = comment.replace('\'', "\\'");
            format!(" COMMENT '{comment}'")
        });
        format!(
            "{}{before_type}{}{}{}",
            name(&field.name),
            field.data_type.sql(),
            if field.nullable { "" } else { " NOT NULL" },
            comment.unwrap_or_default()
        )
    };
    let columns = fields.iter().map(|field| column(field));
    columns.collect::<Vec<_>>().join(separator)
}

/// A name, in backquotes if the parser does not take it without them.
fn name(name: &str) -> Cow<'_, str> {
    let plain = |c: char| c.is_ascii_alphanumeric() || c == '_';
    if name.starts_with(|c: char| !c.is_ascii_digit()) && name.chars().all(plain) {
        Cow::Borrowed(name)
    } else {
        Cow::Owned(quoted_name(&[name]))
    }
}

fn spatial(name: &str, srid: i32) -> Cow<'static, str> {
    Cow::Owned(match srid {
        -1 => format!("{name}(ANY)"),
        srid => format!("{name}({srid})"),
    })
}

fn interval(
    unit: IntervalUnit,
    start: Option<IntervalFieldType>,
    end: Option<IntervalFieldType>,
) -> Cow<'static, str> {
    let field = |field| match field {
        IntervalFieldType::Year => "YEAR",
        IntervalFieldType::Month => "MONTH",
        IntervalFieldType::Day => "DAY",
        IntervalFieldType::Hour => "HOUR",
        IntervalFieldType::Minute => "MINUTE",
        IntervalFieldType::Second => "SECOND",
    };
    let (start, end) = match (unit, start, end) {
        (IntervalUnit::MonthDayNano, _, _) => return "INTERVAL".into(),
        (IntervalUnit::YearMonth, None, _) => ("YEAR", "MONTH"),
        (IntervalUnit::DayTime, None, _) => ("DAY", "SECOND"),
        (_, Some(start), end) => (field(start), field(end.unwrap_or(start))),
    };
    match start == end {
        true => format!("INTERVAL {start}").into(),
        false => format!("INTERVAL {start} TO {end}").into(),
    }
}
