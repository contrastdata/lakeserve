use std::fmt;
use std::fmt::Display;
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, FieldRef, SchemaRef};
use lakeserve_common::spec;
use lakeserve_common::utils::string::escape_meta_characters;
use lakeserve_common_datafusion::session::user_defined_type::ClientUserDefinedTypes;

use crate::error::{SparkError, SparkResult};
use crate::spark::connect as sc;
use crate::spark::connect::data_type::Kind;

/// The Spark schema of `schema` for the session's client. A field keeps its user-defined type
/// only if the client gave that type itself (see [`ClientUserDefinedTypes`]); any other field
/// with UDT metadata, at any depth, is sent as the type's SQL type, so that the client never
/// loads a Python class that someone else chose.
pub(crate) fn to_spark_schema(
    schema: SchemaRef,
    types: &ClientUserDefinedTypes,
) -> SparkResult<sc::DataType> {
    let fields = schema
        .fields()
        .iter()
        .map(|field| client_field(field, types))
        .collect();
    DataType::Struct(fields).try_into()
}

/// `field` without the UDT metadata, at any depth, that the session's client did not give.
fn client_field(field: &FieldRef, types: &ClientUserDefinedTypes) -> FieldRef {
    let data_type = client_data_type(field.data_type(), types);
    let foreign = field
        .metadata()
        .get(spec::SPARK_UDT_METADATA_KEY)
        .is_some_and(|udt| !types.contains(udt));
    if !foreign && &data_type == field.data_type() {
        return Arc::clone(field);
    }
    let mut metadata = field.metadata().clone();
    if foreign {
        metadata.remove(spec::SPARK_UDT_METADATA_KEY);
    }
    Arc::new(
        field
            .as_ref()
            .clone()
            .with_data_type(data_type)
            .with_metadata(metadata),
    )
}

fn client_data_type(data_type: &DataType, types: &ClientUserDefinedTypes) -> DataType {
    match data_type {
        DataType::List(field) => DataType::List(client_field(field, types)),
        DataType::LargeList(field) => DataType::LargeList(client_field(field, types)),
        DataType::ListView(field) => DataType::ListView(client_field(field, types)),
        DataType::LargeListView(field) => DataType::LargeListView(client_field(field, types)),
        DataType::FixedSizeList(field, size) => {
            DataType::FixedSizeList(client_field(field, types), *size)
        }
        DataType::Map(field, sorted) => DataType::Map(client_field(field, types), *sorted),
        DataType::Struct(fields) => DataType::Struct(
            fields
                .iter()
                .map(|field| client_field(field, types))
                .collect(),
        ),
        other => other.clone(),
    }
}

// Since we cannot construct formatter errors when the data type is invalid,
// we write a "?" in the formatter output.
// It is unlikely to encounter invalid data types at runtime, so it should be acceptable
// to handle the error in this way.

fn format_year_month_interval_field(f: &mut fmt::Formatter, field: i32) -> fmt::Result {
    match field {
        0 => write!(f, "year"),
        1 => write!(f, "month"),
        _ => write!(f, "?"),
    }
}

fn format_day_time_interval_field(f: &mut fmt::Formatter, field: i32) -> fmt::Result {
    match field {
        0 => write!(f, "day")?,
        1 => write!(f, "hour")?,
        2 => write!(f, "minute")?,
        3 => write!(f, "second")?,
        _ => write!(f, "?")?,
    }
    Ok(())
}

fn format_type_name(f: &mut fmt::Formatter, data_type: Option<&sc::DataType>) -> fmt::Result {
    let kind = match data_type {
        Some(sc::DataType { kind: Some(x) }) => x,
        _ => return write!(f, "?"),
    };
    match kind {
        Kind::Null(_) => write!(f, "void"),
        Kind::Binary(_) => write!(f, "binary"),
        Kind::Boolean(_) => write!(f, "boolean"),
        Kind::Byte(_) => write!(f, "byte"),
        Kind::Short(_) => write!(f, "short"),
        Kind::Integer(_) => write!(f, "integer"),
        Kind::Long(_) => write!(f, "long"),
        Kind::Float(_) => write!(f, "float"),
        Kind::Double(_) => write!(f, "double"),
        Kind::Decimal(decimal) => {
            write!(f, "decimal(")?;
            if let Some(precision) = decimal.precision {
                write!(f, "{precision}")?;
            } else {
                write!(f, "?")?;
            }
            write!(f, ",")?;
            if let Some(scale) = decimal.scale {
                write!(f, "{scale}")?;
            } else {
                write!(f, "?")?;
            }
            write!(f, ")")
        }
        Kind::String(_) => write!(f, "string"),
        Kind::Char(char) => write!(f, "char({})", char.length),
        Kind::VarChar(varchar) => write!(f, "varchar({})", varchar.length),
        Kind::Date(_) => write!(f, "date"),
        Kind::Timestamp(_) => write!(f, "timestamp"),
        Kind::TimestampNtz(_) => write!(f, "timestamp_ntz"),
        Kind::CalendarInterval(_) => write!(f, "interval"),
        Kind::YearMonthInterval(interval) => match (interval.start_field, interval.end_field) {
            (Some(start), Some(end)) => {
                write!(f, "interval ")?;
                format_year_month_interval_field(f, start)?;
                write!(f, " to ")?;
                format_year_month_interval_field(f, end)
            }
            (Some(start), None) => {
                write!(f, "interval ")?;
                format_year_month_interval_field(f, start)
            }
            (None, Some(end)) => {
                write!(f, "interval ? to ")?;
                format_year_month_interval_field(f, end)
            }
            (None, None) => write!(f, "interval"),
        },
        Kind::DayTimeInterval(interval) => match (interval.start_field, interval.end_field) {
            (Some(start), Some(end)) => {
                write!(f, "interval ")?;
                format_day_time_interval_field(f, start)?;
                write!(f, " to ")?;
                format_day_time_interval_field(f, end)
            }
            (Some(start), None) => {
                write!(f, "interval ")?;
                format_day_time_interval_field(f, start)
            }
            (None, Some(end)) => {
                write!(f, "interval ? to ")?;
                format_day_time_interval_field(f, end)
            }
            (None, None) => write!(f, "interval"),
        },
        Kind::Array(_) => write!(f, "array"),
        Kind::Struct(_) => write!(f, "struct"),
        Kind::Map(_) => write!(f, "map"),
        Kind::Variant(_) => write!(f, "variant"),
        Kind::Udt(udt) => {
            if udt.jvm_class.is_none() && udt.python_class.is_some() {
                write!(f, "pythonuserdefined")
            } else {
                write!(f, "userdefined")
            }
        }
        Kind::Geometry(_) => write!(f, "geometry"),
        Kind::Geography(_) => write!(f, "geography"),
        Kind::Unparsed(_) => write!(f, "unparsed"),
        Kind::Time(_) => write!(f, "time"),
    }
}

fn format_prefix(f: &mut fmt::Formatter, level: i32) -> fmt::Result {
    for _ in 0..(level - 1) {
        write!(f, " |   ")?;
    }
    write!(f, " |-- ")
}

fn format_bool(f: &mut fmt::Formatter, value: bool) -> fmt::Result {
    if value {
        write!(f, "true")
    } else {
        write!(f, "false")
    }
}

fn format_tree_string(
    f: &mut fmt::Formatter,
    data_type: Option<&sc::DataType>,
    max_level: Option<i32>,
    level: i32,
) -> fmt::Result {
    if max_level.is_some_and(|m| m > 0 && level > m) {
        return Ok(());
    }
    let kind = match data_type {
        Some(sc::DataType { kind: Some(x) }) => x,
        _ => return Ok(()),
    };
    match kind {
        Kind::Array(array) => {
            format_prefix(f, level)?;
            write!(f, "element: ")?;
            format_type_name(f, array.element_type.as_deref())?;
            write!(f, " (containsNull = ",)?;
            format_bool(f, array.contains_null)?;
            writeln!(f, ")")?;
            format_tree_string(f, array.element_type.as_deref(), max_level, level + 1)
        }
        Kind::Struct(r#struct) => {
            for field in r#struct.fields.iter() {
                format_prefix(f, level)?;
                write!(f, "{}: ", escape_meta_characters(&field.name))?;
                format_type_name(f, field.data_type.as_ref())?;
                write!(f, " (nullable = ",)?;
                format_bool(f, field.nullable)?;
                writeln!(f, ")")?;
                format_tree_string(f, field.data_type.as_ref(), max_level, level + 1)?;
            }
            Ok(())
        }
        Kind::Map(map) => {
            format_prefix(f, level)?;
            write!(f, "key: ")?;
            format_type_name(f, map.key_type.as_deref())?;
            writeln!(f)?;
            format_tree_string(f, map.key_type.as_deref(), max_level, level + 1)?;

            format_prefix(f, level)?;
            write!(f, "value: ")?;
            format_type_name(f, map.value_type.as_deref())?;
            write!(f, " (valueContainsNull = ",)?;
            format_bool(f, map.value_contains_null)?;
            writeln!(f, ")")?;
            format_tree_string(f, map.value_type.as_deref(), max_level, level + 1)
        }
        _ => Ok(()),
    }
}

struct TreeString<'a> {
    data_type: Option<&'a sc::DataType>,
    max_level: Option<i32>,
}

impl Display for TreeString<'_> {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        writeln!(f, "root")?;
        format_tree_string(f, self.data_type, self.max_level, 1)
    }
}

pub(crate) fn to_tree_string(data_type: &sc::DataType, max_level: Option<i32>) -> String {
    TreeString {
        data_type: Some(data_type),
        max_level,
    }
    .to_string()
}

/// Checks if a field name needs to be quoted in DDL output.
/// Names need quoting if they contain special characters or are reserved keywords.
fn needs_quoting(name: &str) -> bool {
    name.is_empty()
        || name.starts_with(|c: char| c.is_ascii_digit())
        || !name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
}

fn quote_field_name(name: &str) -> String {
    if needs_quoting(name) {
        // Escape backticks by doubling them
        let escaped = name.replace('`', "``");
        format!("`{}`", escaped)
    } else {
        name.to_string()
    }
}

fn format_year_month_interval_field_name(field: i32) -> &'static str {
    match field {
        0 => "YEAR",
        1 => "MONTH",
        _ => "?",
    }
}

fn format_day_time_interval_field_name(field: i32) -> &'static str {
    match field {
        0 => "DAY",
        1 => "HOUR",
        2 => "MINUTE",
        3 => "SECOND",
        _ => "?",
    }
}

fn format_ddl_type(buf: &mut String, data_type: Option<&sc::DataType>) -> SparkResult<()> {
    let kind = match data_type {
        Some(sc::DataType { kind: Some(x) }) => x,
        _ => return Err(SparkError::invalid("missing data type")),
    };
    match kind {
        Kind::Null(_) => buf.push_str("NULL"),
        Kind::Binary(_) => buf.push_str("BINARY"),
        Kind::Boolean(_) => buf.push_str("BOOLEAN"),
        Kind::Byte(_) => buf.push_str("TINYINT"),
        Kind::Short(_) => buf.push_str("SHORT"),
        Kind::Integer(_) => buf.push_str("INT"),
        Kind::Long(_) => buf.push_str("BIGINT"),
        Kind::Float(_) => buf.push_str("FLOAT"),
        Kind::Double(_) => buf.push_str("DOUBLE"),
        Kind::Decimal(decimal) => {
            buf.push_str("DECIMAL(");
            if let Some(precision) = decimal.precision {
                buf.push_str(&precision.to_string());
            } else {
                buf.push('?');
            }
            buf.push(',');
            if let Some(scale) = decimal.scale {
                buf.push_str(&scale.to_string());
            } else {
                buf.push('?');
            }
            buf.push(')');
        }
        Kind::String(_) => buf.push_str("STRING"),
        Kind::Char(char) => {
            buf.push_str("CHAR(");
            buf.push_str(&char.length.to_string());
            buf.push(')');
        }
        Kind::VarChar(var_char) => {
            buf.push_str("VARCHAR(");
            buf.push_str(&var_char.length.to_string());
            buf.push(')');
        }
        Kind::Date(_) => buf.push_str("DATE"),
        Kind::Timestamp(_) => buf.push_str("TIMESTAMP"),
        Kind::TimestampNtz(_) => buf.push_str("TIMESTAMP_NTZ"),
        Kind::CalendarInterval(_) => buf.push_str("INTERVAL"),
        Kind::YearMonthInterval(interval) => match (interval.start_field, interval.end_field) {
            (Some(start), Some(end)) => {
                buf.push_str("INTERVAL ");
                buf.push_str(format_year_month_interval_field_name(start));
                if start != end {
                    buf.push_str(" TO ");
                    buf.push_str(format_year_month_interval_field_name(end));
                }
            }
            (Some(start), None) => {
                buf.push_str("INTERVAL ");
                buf.push_str(format_year_month_interval_field_name(start));
            }
            (None, Some(end)) => {
                buf.push_str("INTERVAL ? TO ");
                buf.push_str(format_year_month_interval_field_name(end));
            }
            (None, None) => {
                buf.push_str("INTERVAL");
            }
        },
        Kind::DayTimeInterval(interval) => match (interval.start_field, interval.end_field) {
            (Some(start), Some(end)) => {
                buf.push_str("INTERVAL ");
                buf.push_str(format_day_time_interval_field_name(start));
                if start != end {
                    buf.push_str(" TO ");
                    buf.push_str(format_day_time_interval_field_name(end));
                }
            }
            (Some(start), None) => {
                buf.push_str("INTERVAL ");
                buf.push_str(format_day_time_interval_field_name(start));
            }
            (None, Some(end)) => {
                buf.push_str("INTERVAL ? TO ");
                buf.push_str(format_day_time_interval_field_name(end));
            }
            (None, None) => {
                buf.push_str("INTERVAL");
            }
        },
        Kind::Array(array) => {
            buf.push_str("ARRAY<");
            format_ddl_type(buf, array.element_type.as_deref())?;
            buf.push('>');
        }
        Kind::Struct(r#struct) => {
            buf.push_str("STRUCT<");
            for (i, field) in r#struct.fields.iter().enumerate() {
                if i > 0 {
                    buf.push_str(", ");
                }
                buf.push_str(&quote_field_name(&field.name));
                buf.push_str(": ");
                format_ddl_type(buf, field.data_type.as_ref())?;
                if !field.nullable {
                    buf.push_str(" NOT NULL");
                }
            }
            buf.push('>');
        }
        Kind::Map(map) => {
            buf.push_str("MAP<");
            format_ddl_type(buf, map.key_type.as_deref())?;
            buf.push_str(", ");
            format_ddl_type(buf, map.value_type.as_deref())?;
            buf.push('>');
        }
        Kind::Variant(_) => buf.push_str("VARIANT"),
        Kind::Udt(udt) => {
            if udt.jvm_class.is_none() && udt.python_class.is_some() {
                buf.push_str("PYTHONUSERDEFINED");
            } else {
                buf.push_str("USERDEFINED");
            }
        }
        Kind::Geometry(_) => buf.push_str("GEOMETRY"),
        Kind::Geography(_) => buf.push_str("GEOGRAPHY"),
        Kind::Unparsed(unparsed) => {
            // For unparsed types, output the original string
            buf.push_str(&unparsed.data_type_string);
        }
        Kind::Time(time) => match time.precision {
            Some(p) => {
                buf.push_str("TIME(");
                buf.push_str(&p.to_string());
                buf.push(')');
            }
            None => buf.push_str("TIME"),
        },
    }
    Ok(())
}

pub(crate) fn to_ddl_string(data_type: &sc::DataType) -> SparkResult<String> {
    let mut buf = String::new();
    let kind = match data_type {
        sc::DataType { kind: Some(x) } => x,
        _ => return Ok(buf),
    };
    match kind {
        Kind::Struct(r#struct) => {
            for (i, field) in r#struct.fields.iter().enumerate() {
                if i > 0 {
                    buf.push_str(", ");
                }
                buf.push_str(&quote_field_name(&field.name));
                buf.push(' ');
                format_ddl_type(&mut buf, field.data_type.as_ref())?;
                if !field.nullable {
                    buf.push_str(" NOT NULL");
                }
            }
        }
        _ => format_ddl_type(&mut buf, Some(data_type))?,
    }

    Ok(buf)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use datafusion::arrow::datatypes::{Field, Schema};

    use super::*;

    const PICKLE: &str = "gASVcGlja2xlZCBjbGFzcw==";

    /// The UDT metadata of a Python user-defined type whose class is pickled.
    fn udt_metadata() -> SparkResult<String> {
        Ok(serde_json::to_string(&spec::SparkUdtMetadata {
            jvm_class: None,
            python_class: Some("app.PointUDT".to_string()),
            serialized_python_class: Some(PICKLE.to_string()),
        })?)
    }

    fn udt_field(name: &str, metadata: &str) -> Field {
        Field::new(name, DataType::Int64, true).with_metadata(HashMap::from([(
            spec::SPARK_UDT_METADATA_KEY.to_string(),
            metadata.to_string(),
        )]))
    }

    /// A schema with the user-defined type at the top level, in a struct, in an array and as a
    /// map value.
    fn schema(metadata: &str) -> SchemaRef {
        let entries = Field::new(
            "entries",
            DataType::Struct(
                vec![
                    Field::new("key", DataType::Utf8, false),
                    udt_field("value", metadata),
                ]
                .into(),
            ),
            false,
        );
        Arc::new(Schema::new(vec![
            udt_field("top", metadata),
            Field::new(
                "nested",
                DataType::Struct(vec![udt_field("point", metadata)].into()),
                true,
            ),
            Field::new(
                "array",
                DataType::List(Arc::new(udt_field("item", metadata))),
                true,
            ),
            Field::new("map", DataType::Map(Arc::new(entries), false), true),
        ]))
    }

    #[test]
    fn test_spark_schema_sends_foreign_user_defined_types_as_their_sql_type() -> SparkResult<()> {
        let types = ClientUserDefinedTypes::new();
        let spark = to_spark_schema(schema(&udt_metadata()?), &types)?;
        let text = format!("{spark:?}");
        assert!(!text.contains("Udt("), "{text}");
        assert!(!text.contains(PICKLE), "{text}");
        assert!(!text.contains("app.PointUDT"), "{text}");
        assert_eq!(
            to_ddl_string(&spark)?,
            "top BIGINT, nested STRUCT<point: BIGINT>, array ARRAY<BIGINT>, map MAP<STRING, BIGINT>"
        );
        Ok(())
    }

    #[test]
    fn test_spark_schema_keeps_the_user_defined_types_that_the_client_gave() -> SparkResult<()> {
        let metadata = udt_metadata()?;
        let types = ClientUserDefinedTypes::new();
        types.insert(&metadata);
        let spark = to_spark_schema(schema(&metadata), &types)?;
        assert_eq!(format!("{spark:?}").matches(PICKLE).count(), 4);
        assert_eq!(
            to_ddl_string(&spark)?,
            "top PYTHONUSERDEFINED, nested STRUCT<point: PYTHONUSERDEFINED>, \
             array ARRAY<PYTHONUSERDEFINED>, map MAP<STRING, PYTHONUSERDEFINED>"
        );
        // The same class with another pickle is not the type that the client gave.
        let other = metadata.replace(PICKLE, "b3RoZXI=");
        let spark = to_spark_schema(schema(&other), &types)?;
        assert!(!format!("{spark:?}").contains("Udt("));
        Ok(())
    }
}
