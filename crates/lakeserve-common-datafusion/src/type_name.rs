//! Spark's names of types.

use datafusion::arrow::datatypes::{DataType, IntervalUnit, TimeUnit};
use datafusion_common::{Result, not_impl_err, plan_err};

/// Spark's name of a type, as `typeof` gives it.
pub fn spark_type_to_string(data_type: &DataType) -> Result<String> {
    match data_type {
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
        | DataType::LargeListView(field) => Ok(format!(
            "array<{}>",
            spark_type_to_string(field.data_type())?
        )),
        DataType::Struct(fields) => {
            let fields = fields
                .iter()
                .map(|field| {
                    Ok(format!(
                        "{}:{}",
                        field.name(),
                        spark_type_to_string(field.data_type())?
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
                spark_type_to_string(key_field.data_type())?,
                spark_type_to_string(value_field.data_type())?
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
