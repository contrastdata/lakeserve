//! The metrics that a query observed, as the responses of Spark Connect have them.

use datafusion::arrow::array::{Array, ArrayRef, RecordBatch, StructArray};
use datafusion::arrow::datatypes::{Decimal128Type, DecimalType, Field};
use datafusion::scalar::ScalarValue;
use lakeserve_common_datafusion::observation::Observation;

use crate::error::{SparkError, SparkResult};
use crate::spark::connect::execute_plan_response::ObservedMetrics;
use crate::spark::connect::expression::Literal;
use crate::spark::connect::expression::literal::{
    Array as ArrayLiteral, CalendarInterval, Decimal, LiteralType, Map, Struct, Time,
};
use crate::spark::connect::{DataType, data_type as sdt};

const NANOSECONDS_PER_MICROSECOND: i64 = 1_000;

/// The metrics of `observation`, whose only row `row` has.
pub(crate) fn observed_metrics(
    observation: &Observation,
    row: &RecordBatch,
) -> SparkResult<ObservedMetrics> {
    let schema = row.schema();
    let values = schema.fields().iter().zip(row.columns());
    Ok(ObservedMetrics {
        name: observation.name().to_string(),
        values: values
            .map(|(field, column)| literal(field, column, 0))
            .collect::<SparkResult<_>>()?,
        keys: observation.keys().to_vec(),
        plan_id: observation.plan_id().unwrap_or_default(),
        ..Default::default()
    })
}

/// The value of `array`, a column of `field`, at `row`.
fn literal(field: &Field, array: &ArrayRef, row: usize) -> SparkResult<Literal> {
    let spark_type = spark_type(field)?;
    let value = ScalarValue::try_from_array(array, row)?;
    if value.is_null() {
        return Ok(Literal {
            data_type: Some(spark_type.clone()),
            literal_type: Some(LiteralType::Null(spark_type)),
        });
    }
    let literal_type = match value {
        ScalarValue::Boolean(Some(x)) => LiteralType::Boolean(x),
        ScalarValue::Int8(Some(x)) => LiteralType::Byte(x.into()),
        ScalarValue::Int16(Some(x)) => LiteralType::Short(x.into()),
        ScalarValue::Int32(Some(x)) => LiteralType::Integer(x),
        ScalarValue::Int64(Some(x)) => LiteralType::Long(x),
        ScalarValue::Float32(Some(x)) => LiteralType::Float(x),
        ScalarValue::Float64(Some(x)) => LiteralType::Double(x),
        ScalarValue::Decimal128(Some(x), precision, scale) => LiteralType::Decimal(Decimal {
            value: Decimal128Type::format_decimal(x, precision, scale),
            precision: Some(precision.into()),
            scale: Some(scale.into()),
        }),
        ScalarValue::Utf8(Some(x))
        | ScalarValue::LargeUtf8(Some(x))
        | ScalarValue::Utf8View(Some(x)) => LiteralType::String(x),
        ScalarValue::Binary(Some(x))
        | ScalarValue::LargeBinary(Some(x))
        | ScalarValue::BinaryView(Some(x)) => LiteralType::Binary(x),
        ScalarValue::Date32(Some(x)) => LiteralType::Date(x),
        ScalarValue::TimestampMicrosecond(Some(x), Some(_)) => LiteralType::Timestamp(x),
        ScalarValue::TimestampMicrosecond(Some(x), None) => LiteralType::TimestampNtz(x),
        ScalarValue::Time32Second(Some(x)) => time(i64::from(x) * 1_000_000_000, 0),
        ScalarValue::Time32Millisecond(Some(x)) => time(i64::from(x) * 1_000_000, 3),
        ScalarValue::Time64Microsecond(Some(x)) => time(x * NANOSECONDS_PER_MICROSECOND, 6),
        ScalarValue::IntervalYearMonth(Some(x)) => LiteralType::YearMonthInterval(x),
        ScalarValue::DurationMicrosecond(Some(x)) => LiteralType::DayTimeInterval(x),
        ScalarValue::IntervalMonthDayNano(Some(x)) => {
            LiteralType::CalendarInterval(CalendarInterval {
                months: x.months,
                days: x.days,
                microseconds: x.nanoseconds / NANOSECONDS_PER_MICROSECOND,
            })
        }
        ScalarValue::List(list) => array_literal(&list.value(0), list.value_field())?,
        ScalarValue::Struct(row) => struct_literal(&row, spark_type.clone())?,
        ScalarValue::Map(map) => map_literal(&map.value(0))?,
        other => {
            return Err(SparkError::unsupported(format!(
                "observed metrics of type {}",
                other.data_type()
            )));
        }
    };
    let nested = matches!(
        literal_type,
        LiteralType::Array(_) | LiteralType::Map(_) | LiteralType::Struct(_)
    );
    Ok(Literal {
        data_type: nested.then_some(spark_type),
        literal_type: Some(literal_type),
    })
}

fn time(nano: i64, precision: i32) -> LiteralType {
    LiteralType::Time(Time {
        nano,
        precision: Some(precision),
    })
}

/// The Spark type of `field`.
fn spark_type(field: &Field) -> SparkResult<DataType> {
    let field = sdt::StructField::try_from(field.clone())?;
    Ok(field.data_type.unwrap_or_default())
}

/// The values of `array`, a column of `field`.
fn literals(field: &Field, array: &ArrayRef) -> SparkResult<Vec<Literal>> {
    (0..array.len())
        .map(|row| literal(field, array, row))
        .collect()
}

// Clients read the types of nested values from these fields, which Spark still fills.

fn array_literal(elements: &ArrayRef, field: &Field) -> SparkResult<LiteralType> {
    #[expect(deprecated)]
    Ok(LiteralType::Array(ArrayLiteral {
        element_type: Some(spark_type(field)?),
        elements: literals(field, elements)?,
    }))
}

fn map_literal(entries: &StructArray) -> SparkResult<LiteralType> {
    let ([key, value], [keys, values]) = (entries.fields().as_ref(), entries.columns()) else {
        return Err(SparkError::internal(
            "a map has entries of a key and a value",
        ));
    };
    #[expect(deprecated)]
    Ok(LiteralType::Map(Map {
        key_type: Some(spark_type(key)?),
        value_type: Some(spark_type(value)?),
        keys: literals(key, keys)?,
        values: literals(value, values)?,
    }))
}

fn struct_literal(row: &StructArray, struct_type: DataType) -> SparkResult<LiteralType> {
    let fields = row.fields().iter().zip(row.columns());
    #[expect(deprecated)]
    Ok(LiteralType::Struct(Struct {
        struct_type: Some(struct_type),
        elements: fields
            .map(|(field, column)| literal(field, column, 0))
            .collect::<SparkResult<_>>()?,
    }))
}
