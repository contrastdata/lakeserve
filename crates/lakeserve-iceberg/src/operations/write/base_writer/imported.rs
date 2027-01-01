//! What the footer of a Parquet file that another program wrote tells of a table's columns.

use parquet::basic::{ConvertedType, LogicalType, Repetition, TimeUnit};
use parquet::file::statistics::{Statistics, ValueStatistics};
use parquet::schema::types::{ColumnDescriptor, SchemaDescriptor, Type as ParquetType};

use super::data_file_writer::parquet_statistics_bounds;
use crate::spec::types::PrimitiveType;
use crate::spec::{Datum, MappedField, NameMapping};

/// Whether a field of the file has an ID. Such a file is read by its IDs, and any other by its
/// names.
pub(super) fn has_field_ids(schema: &SchemaDescriptor) -> bool {
    fn any(node: &ParquetType) -> bool {
        node.get_basic_info().has_id()
            || (node.is_group() && node.get_fields().iter().any(|field| any(field)))
    }
    schema
        .root_schema()
        .get_fields()
        .iter()
        .any(|field| any(field))
}

/// The ID that `mapping` gives the column at `path`, a path of names in the file's schema.
pub(super) fn mapped_field_id(
    schema: &SchemaDescriptor,
    path: &[String],
    mapping: &NameMapping,
) -> Option<i32> {
    let mut node = schema.root_schema();
    let mut parent: Option<&MappedField> = None;
    for (depth, name) in path.iter().enumerate() {
        node = node
            .get_fields()
            .iter()
            .find(|field| field.name() == name)?
            .as_ref();
        let field = match parent {
            None => named(mapping.fields().iter(), name),
            Some(parent) => named(parent.fields().iter().map(AsRef::as_ref), name),
        };
        // The repeated group of a list or a map has no field of its own.
        let repeats = parent.is_some()
            && depth + 1 < path.len()
            && node.get_basic_info().repetition() == Repetition::REPEATED;
        if field.is_none() && !repeats {
            return None;
        }
        parent = field.or(parent);
    }
    parent?.field_id()
}

fn named<'a>(
    mut fields: impl Iterator<Item = &'a MappedField>,
    name: &String,
) -> Option<&'a MappedField> {
    fields.find(|field| field.names().contains(name))
}

/// The bounds that `statistics` give a column of `iceberg_type`, where the file stores the
/// column as that type or one that widens to it. The numbers of any other, such as the
/// milliseconds of a timestamp, are not the column's.
///
/// Few programs say whether their statistics are exact. Those of numbers always are, and a
/// shortened string is still a bound.
pub(super) fn statistics_bounds(
    column: &ColumnDescriptor,
    statistics: &Statistics,
    iceberg_type: &PrimitiveType,
) -> (Option<Datum>, Option<Datum>) {
    if !stores(column, statistics, iceberg_type) {
        return (None, None);
    }
    let statistics = match (statistics, iceberg_type) {
        (Statistics::Int32(values), PrimitiveType::Long) => {
            Statistics::Int64(exact(values, |value| i64::from(*value)))
        }
        (Statistics::Float(values), PrimitiveType::Double) => {
            Statistics::Double(exact(values, |value| f64::from(*value)))
        }
        (Statistics::Boolean(values), _) => Statistics::Boolean(exact(values, Clone::clone)),
        (Statistics::Int32(values), _) => Statistics::Int32(exact(values, Clone::clone)),
        (Statistics::Int64(values), _) => Statistics::Int64(exact(values, Clone::clone)),
        (Statistics::Float(values), _) => Statistics::Float(exact(values, Clone::clone)),
        (Statistics::Double(values), _) => Statistics::Double(exact(values, Clone::clone)),
        (Statistics::ByteArray(values), PrimitiveType::String | PrimitiveType::Binary) => {
            Statistics::ByteArray(exact(values, Clone::clone))
        }
        (Statistics::FixedLenByteArray(values), _) => {
            Statistics::FixedLenByteArray(exact(values, Clone::clone))
        }
        (other, _) => other.clone(),
    };
    let (lower, upper) = parquet_statistics_bounds(&statistics, iceberg_type);
    (
        lower.filter(|bound| !is_nan(bound)),
        upper.filter(|bound| !is_nan(bound)),
    )
}

fn stores(
    column: &ColumnDescriptor,
    statistics: &Statistics,
    iceberg_type: &PrimitiveType,
) -> bool {
    use PrimitiveType::*;

    let converted = column.converted_type();
    let logical = column.logical_type_ref();
    // The unit of a time or timestamp, and whether it is in UTC.
    let time = match (logical, converted) {
        (Some(LogicalType::Timestamp(time)), _) => Some((&time.unit, time.is_adjusted_to_u_t_c)),
        (Some(LogicalType::Time(time)), _) => Some((&time.unit, time.is_adjusted_to_u_t_c)),
        (None, ConvertedType::TIMESTAMP_MICROS | ConvertedType::TIME_MICROS) => {
            Some((&TimeUnit::MICROS, true))
        }
        _ => None,
    };
    match iceberg_type {
        Boolean | Float | Double => true,
        Int | Long => {
            matches!(
                converted,
                ConvertedType::NONE
                    | ConvertedType::INT_8
                    | ConvertedType::INT_16
                    | ConvertedType::INT_32
                    | ConvertedType::INT_64
            ) && time.is_none()
        }
        Date => converted == ConvertedType::DATE,
        Decimal { scale, .. } => {
            converted == ConvertedType::DECIMAL
                && i64::from(column.type_scale()) == i64::from(*scale)
                && ordered_bytes(column, statistics)
        }
        Time => matches!(time, Some((TimeUnit::MICROS, _))),
        Timestamp => matches!(time, Some((TimeUnit::MICROS, false))),
        Timestamptz => matches!(time, Some((TimeUnit::MICROS, true))),
        TimestampNs => matches!(time, Some((TimeUnit::NANOS, false))),
        TimestamptzNs => matches!(time, Some((TimeUnit::NANOS, true))),
        String => converted == ConvertedType::UTF8 && ordered_bytes(column, statistics),
        Binary => converted == ConvertedType::NONE && ordered_bytes(column, statistics),
        _ => false,
    }
}

/// Whether the statistics are of whole values in the column's order. The fields that Parquet
/// used first were filled by comparing signed bytes, whatever the type.
fn ordered_bytes(column: &ColumnDescriptor, statistics: &Statistics) -> bool {
    match statistics {
        Statistics::ByteArray(_) => !statistics.is_min_max_deprecated(),
        Statistics::FixedLenByteArray(values) => {
            let whole = |value: Option<&parquet::data_type::FixedLenByteArray>| {
                value.is_none_or(|value| value.data().len() as i64 == column.type_length() as i64)
            };
            !statistics.is_min_max_deprecated()
                && whole(values.min_opt())
                && whole(values.max_opt())
        }
        _ => true,
    }
}

/// The bounds of `values`, converted and said to be exact.
fn exact<T, U>(values: &ValueStatistics<T>, convert: impl Fn(&T) -> U) -> ValueStatistics<U> {
    let (min, max) = (
        values.min_opt().map(&convert),
        values.max_opt().map(&convert),
    );
    ValueStatistics::new(min, max, None, None, false)
}

fn is_nan(bound: &Datum) -> bool {
    use crate::spec::types::values::PrimitiveLiteral::{Double, Float};
    matches!(&bound.literal, Float(value) if value.is_nan())
        || matches!(&bound.literal, Double(value) if value.is_nan())
}
