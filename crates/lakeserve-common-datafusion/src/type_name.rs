//! Spark's names of types.

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, Fields, IntervalUnit, TimeUnit};
use datafusion_common::{Result, not_impl_err, plan_err};
use lakeserve_common::geoarrow::spatial::SpatialType;
use lakeserve_common::spec::{
    IntervalFieldType, IntervalUnit as SparkIntervalUnit, SPARK_INTERVAL_METADATA_KEY,
    SparkIntervalMetadata,
};

use crate::column_metadata::column_comment;
use crate::variant::{is_marked_variant_storage_type, is_variant_storage_field};

/// Spark's name of the type of `field`, as `typeof` gives it. The field tells the units of an interval,
/// which its data type does not.
pub fn spark_field_type_to_string(field: &Field) -> Result<String> {
    let metadata = field.metadata().get(SPARK_INTERVAL_METADATA_KEY);
    match metadata.and_then(|json| SparkIntervalMetadata::from_json(json).ok()) {
        Some(interval) => Ok(interval_to_string(interval)),
        None if let Some(spatial) = SpatialType::of(field)? => Ok(spatial.to_string()),
        None => spark_type_to_string(field.data_type()),
    }
}

/// Spark's name of the type of `field` in an error message.
pub fn spark_sql_type(field: &Field) -> String {
    match field.data_type() {
        _ if is_variant_storage_field(field) => "VARIANT".to_string(),
        DataType::Struct(fields) => {
            let field = |field: &Arc<Field>| {
                let null = if field.is_nullable() { "" } else { " NOT NULL" };
                let comment =
                    column_comment(field).map(|x| format!(" COMMENT {}", string_literal(&x)));
                let (name, comment) = (field.name(), comment.unwrap_or_default());
                format!("{name}: {}{null}{comment}", spark_sql_type(field))
            };
            let fields = fields.iter().map(field).collect::<Vec<_>>();
            format!("STRUCT<{}>", fields.join(", "))
        }
        DataType::List(field) | DataType::LargeList(field) | DataType::FixedSizeList(field, _) => {
            format!("ARRAY<{}>", spark_sql_type(field))
        }
        DataType::Map(entries, _) => match entries.data_type() {
            DataType::Struct(entry) => {
                let entry = entry.iter().map(|field| spark_sql_type(field));
                format!("MAP<{}>", entry.collect::<Vec<_>>().join(", "))
            }
            other => other.to_string(),
        },
        other => spark_field_type_to_string(field)
            .unwrap_or_else(|_| other.to_string())
            .to_uppercase(),
    }
}

/// `text` as a string of SQL.
pub fn string_literal(text: &str) -> String {
    format!("'{}'", text.replace('\\', "\\\\").replace('\'', "\\'"))
}

/// Columns as the tree that Spark's `printSchema` shows.
pub fn schema_tree(columns: Fields) -> Result<String> {
    let mut tree = "root\n".to_string();
    push_children(&mut tree, &DataType::Struct(columns), 0)?;
    Ok(tree)
}

/// Adds a line to `tree` for each part of a nested type, and below it those of its own parts.
fn push_children(tree: &mut String, parent: &DataType, depth: usize) -> Result<()> {
    let mut push = |name: &str, child: &Field, null: Option<&str>| {
        let indent = " |   ".repeat(depth);
        let null = null.map(|label| format!(" ({label} = {})", child.is_nullable()));
        let (type_name, null) = (tree_type_name(child)?, null.unwrap_or_default());
        tree.push_str(&format!("{indent} |-- {name}: {type_name}{null}\n"));
        push_children(tree, child.data_type(), depth + 1)
    };
    match parent {
        data_type if is_marked_variant_storage_type(data_type) => {}
        DataType::Struct(fields) => {
            for field in fields {
                push(field.name(), field, Some("nullable"))?;
            }
        }
        DataType::List(element)
        | DataType::LargeList(element)
        | DataType::FixedSizeList(element, _) => push("element", element, Some("containsNull"))?,
        DataType::Map(entries, _) => {
            if let DataType::Struct(entry) = entries.data_type()
                && let [key, value] = entry.as_ref()
            {
                push("key", key, None)?;
                push("value", value, Some("valueContainsNull"))?;
            }
        }
        _ => {}
    }
    Ok(())
}

/// Spark's name of a type where it is not that of SQL, as `DataType.typeName` has it.
fn tree_type_name(field: &Field) -> Result<String> {
    let name = match field.data_type() {
        data_type if is_marked_variant_storage_type(data_type) => "variant",
        DataType::Struct(_) => "struct",
        DataType::List(_) | DataType::LargeList(_) | DataType::FixedSizeList(..) => "array",
        DataType::Map(..) => "map",
        _ => {
            let name = spark_field_type_to_string(field)?;
            return Ok(match name.as_str() {
                "tinyint" => "byte".to_string(),
                "smallint" => "short".to_string(),
                "int" => "integer".to_string(),
                "bigint" => "long".to_string(),
                _ => name,
            });
        }
    };
    Ok(name.to_string())
}

/// Whether Spark's types of two fields are the same, apart from what in them can be NULL.
pub fn is_same_spark_type(left: &Field, right: &Field) -> bool {
    use DataType::*;
    let all = |left: &Fields, right: &Fields, names: bool| {
        left.len() == right.len()
            && left.iter().zip(right).all(|(left, right)| {
                (!names || left.name() == right.name()) && is_same_spark_type(left, right)
            })
    };
    match (left.data_type(), right.data_type()) {
        (
            List(left) | LargeList(left) | FixedSizeList(left, _),
            List(right) | LargeList(right) | FixedSizeList(right, _),
        ) => is_same_spark_type(left, right),
        (Map(left, _), Map(right, _)) => match (left.data_type(), right.data_type()) {
            // The names of a map's entries are not those of fields.
            (Struct(left), Struct(right)) => all(left, right, false),
            _ => false,
        },
        (left, right)
            if is_marked_variant_storage_type(left) || is_marked_variant_storage_type(right) =>
        {
            is_marked_variant_storage_type(left) && is_marked_variant_storage_type(right)
        }
        (Struct(left), Struct(right)) => all(left, right, true),
        _ => spark_sql_type(left) == spark_sql_type(right),
    }
}

const INTERVAL_FIELDS: [(IntervalFieldType, &str); 6] = [
    (IntervalFieldType::Year, "year"),
    (IntervalFieldType::Month, "month"),
    (IntervalFieldType::Day, "day"),
    (IntervalFieldType::Hour, "hour"),
    (IntervalFieldType::Minute, "minute"),
    (IntervalFieldType::Second, "second"),
];

fn interval_to_string(interval: SparkIntervalMetadata) -> String {
    let name = |of: IntervalFieldType| {
        let mut fields = INTERVAL_FIELDS.iter();
        fields.find_map(|(field, name)| (*field == of).then_some(*name))
    };
    let start = name(interval.start_field()).unwrap_or_default();
    let end = name(interval.end_field()).unwrap_or_default();
    if start == end {
        format!("interval {start}")
    } else {
        format!("interval {start} to {end}")
    }
}

/// The interval type with a name that [`spark_field_type_to_string`] gives.
pub fn spark_interval_type(name: &str) -> Option<SparkIntervalMetadata> {
    let fields = name.strip_prefix("interval ")?;
    let (start, end) = fields.split_once(" to ").unwrap_or((fields, fields));
    let field = |of: &str| {
        let mut fields = INTERVAL_FIELDS.iter();
        fields.find_map(|(field, name)| (*name == of).then_some(*field))
    };
    let unit = if matches!(start, "year" | "month") {
        SparkIntervalUnit::YearMonth
    } else {
        SparkIntervalUnit::DayTime
    };
    SparkIntervalMetadata::try_new(unit, Some(field(start)?), Some(field(end)?)).ok()?
}

/// Spark's name of a type, as `typeof` gives it.
pub fn spark_type_to_string(data_type: &DataType) -> Result<String> {
    match data_type {
        data_type if is_marked_variant_storage_type(data_type) => Ok("variant".to_string()),
        DataType::Null => Ok("void".to_string()),
        DataType::Binary
        | DataType::FixedSizeBinary(_)
        | DataType::LargeBinary
        | DataType::BinaryView => Ok("binary".to_string()),
        DataType::Boolean => Ok("boolean".to_string()),
        DataType::Int8 => Ok("tinyint".to_string()),
        DataType::Int16 => Ok("smallint".to_string()),
        DataType::Int32 => Ok("int".to_string()),
        DataType::Int64 => Ok("bigint".to_string()),
        DataType::UInt8 => Ok("unsigned tinyint".to_string()),
        DataType::UInt16 => Ok("unsigned smallint".to_string()),
        DataType::UInt32 => Ok("unsigned int".to_string()),
        DataType::UInt64 => Ok("unsigned bigint".to_string()),
        DataType::Float16 => Ok("half float".to_string()),
        DataType::Float32 => Ok("float".to_string()),
        DataType::Float64 => Ok("double".to_string()),
        DataType::Decimal128(precision, scale) | DataType::Decimal256(precision, scale) => {
            Ok(format!("decimal({precision},{scale})"))
        }
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => Ok("string".to_string()),
        DataType::Date32 => Ok("date".to_string()),
        DataType::Date64 => Ok("date64".to_string()),
        DataType::Time32(TimeUnit::Second) => Ok("time(0)".to_string()),
        DataType::Time32(TimeUnit::Millisecond) => Ok("time(3)".to_string()),
        DataType::Time64(TimeUnit::Microsecond) => Ok("time(6)".to_string()),
        DataType::Time64(TimeUnit::Nanosecond) => Ok("time(9)".to_string()),
        DataType::Time32(time_unit) => Ok(format!("time32({})", time_unit_to_string(time_unit))),
        DataType::Time64(time_unit) => Ok(format!("time64({})", time_unit_to_string(time_unit))),
        DataType::Duration(TimeUnit::Microsecond) => Ok("interval day to second".to_string()),
        DataType::Duration(time_unit) => {
            Ok(format!("duration({})", time_unit_to_string(time_unit)))
        }
        DataType::Timestamp(_time_unit, Some(_)) => Ok("timestamp".to_string()),
        DataType::Timestamp(_time_unit, None) => Ok("timestamp_ntz".to_string()),
        DataType::Interval(IntervalUnit::MonthDayNano) => Ok("interval".to_string()),
        DataType::Interval(IntervalUnit::YearMonth) => Ok("interval year to month".to_string()),
        DataType::Interval(IntervalUnit::DayTime) => Ok("interval day to second".to_string()),
        DataType::List(field)
        | DataType::FixedSizeList(field, _)
        | DataType::LargeList(field)
        | DataType::ListView(field)
        | DataType::LargeListView(field) => {
            Ok(format!("array<{}>", spark_field_type_to_string(field)?))
        }
        DataType::Struct(fields) => {
            let fields = fields
                .iter()
                .map(|field| {
                    Ok(format!(
                        "{}:{}",
                        field.name(),
                        spark_field_type_to_string(field)?
                    ))
                })
                .collect::<Result<Vec<String>>>()?;
            Ok(format!("struct<{}>", fields.join(",")))
        }
        DataType::Map(field, _keys_sorted) => {
            let DataType::Struct(fields) = field.data_type() else {
                return plan_err!("expected a struct field for map data type");
            };
            let [key_field, value_field] = fields.as_ref() else {
                return plan_err!("expected a struct field with two fields for map data type");
            };
            Ok(format!(
                "map<{},{}>",
                spark_field_type_to_string(key_field)?,
                spark_field_type_to_string(value_field)?
            ))
        }
        DataType::Union(_union_fields, _union_mode) => {
            // TODO: Add union_fields and union_mode
            Ok("union".to_string())
        }
        DataType::Dictionary(key_type, value_type) => Ok(format!(
            "dictionary<{},{}>",
            spark_type_to_string(key_type)?,
            spark_type_to_string(value_type)?
        )),
        DataType::RunEndEncoded(_, _) | DataType::Decimal32(_, _) | DataType::Decimal64(_, _) => {
            not_impl_err!("data type: {data_type:?}")
        }
    }
}

fn time_unit_to_string(unit: &TimeUnit) -> &'static str {
    match unit {
        TimeUnit::Second => "second",
        TimeUnit::Millisecond => "millisecond",
        TimeUnit::Microsecond => "microsecond",
        TimeUnit::Nanosecond => "nanosecond",
    }
}

/// Whether the type of `field` is INTERVAL, which has months, days and microseconds. The interval
/// types with fields are numbers of one unit, which more formats can store.
pub fn is_calendar_interval(field: &Field) -> bool {
    matches!(
        field.data_type(),
        DataType::Interval(IntervalUnit::MonthDayNano | IntervalUnit::DayTime)
    )
}
