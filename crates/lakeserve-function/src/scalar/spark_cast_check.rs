//! Which types Spark casts to which others.
//! <https://github.com/apache/spark/blob/v4.1.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/Cast.scala>

use datafusion::arrow::datatypes::{DataType, Field, IntervalUnit, TimeUnit};
use lakeserve_common_datafusion::type_name::spark_sql_type;
use lakeserve_common_datafusion::variant::is_variant_storage_field;

use crate::scalar::spark_cast::SparkCastMode;
use crate::scalar::spark_numeric_cast::decimal_cast_can_overflow;

/// Spark's error for a cast from the type of `from` to that of `to`, if it has none.
pub fn cast_mismatch(from: &Field, to: &Field, mode: SparkCastMode) -> Option<String> {
    use Kind::*;
    if can_cast(from, to, mode) {
        return None;
    }
    let hint = match (Kind::of(from), Kind::of(to)) {
        _ if mode == SparkCastMode::Legacy => None,
        (kind, Date) if kind.is_numeric() => Some("`DATE_FROM_UNIX_DATE`"),
        (Date, kind) if kind.is_numeric() => Some("`UNIX_DATE`"),
        _ => None,
    };
    let (from_type, to_type) = (spark_sql_type(from), spark_sql_type(to));
    let mismatch = format!("cannot cast \"{from_type}\" to \"{to_type}\"");
    const RESOLVE: &str = "Cannot resolve the cast due to data type mismatch";
    Some(if let Some(function) = hint {
        format!(
            "[DATATYPE_MISMATCH.CAST_WITH_FUNC_SUGGESTION] {RESOLVE}: {mismatch}. To convert values from \"{from_type}\" to \"{to_type}\", you can use the functions {function} instead."
        )
    } else if mode == SparkCastMode::Fail && can_cast(from, to, SparkCastMode::Legacy) {
        format!(
            "[DATATYPE_MISMATCH.CAST_WITH_CONF_SUGGESTION] {RESOLVE}: {mismatch} with ANSI mode on. If you have to cast \"{from_type}\" to \"{to_type}\", you can set \"spark.sql.ansi.enabled\" as 'false'."
        )
    } else {
        format!("[DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION] {RESOLVE}: {mismatch}.")
    })
}

/// What Spark's rules tell apart of types that are not nested.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Null,
    String,
    Binary,
    Boolean,
    Integer,
    Float,
    Decimal,
    Date,
    Timestamp,
    TimestampNtz,
    Time,
    DayTime,
    YearMonth,
    Calendar,
    /// Not a type of Spark's, or a nested one.
    Other,
}

impl Kind {
    fn of(field: &Field) -> Self {
        match field.data_type() {
            DataType::Null => Self::Null,
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => Self::String,
            DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView
            | DataType::FixedSizeBinary(_) => Self::Binary,
            DataType::Boolean => Self::Boolean,
            DataType::Float16 | DataType::Float32 | DataType::Float64 => Self::Float,
            data_type if data_type.is_integer() => Self::Integer,
            data_type if data_type.is_decimal() => Self::Decimal,
            DataType::Date32 | DataType::Date64 => Self::Date,
            DataType::Timestamp(_, Some(_)) => Self::Timestamp,
            DataType::Timestamp(_, None) => Self::TimestampNtz,
            DataType::Time32(_) | DataType::Time64(_) => Self::Time,
            DataType::Duration(TimeUnit::Microsecond) => Self::DayTime,
            DataType::Interval(IntervalUnit::YearMonth) => Self::YearMonth,
            DataType::Interval(IntervalUnit::MonthDayNano) => Self::Calendar,
            _ => Self::Other,
        }
    }

    fn is_numeric(self) -> bool {
        matches!(self, Self::Integer | Self::Float | Self::Decimal)
    }
}

fn can_cast(from: &Field, to: &Field, mode: SparkCastMode) -> bool {
    use DataType::{FixedSizeList, LargeList, List, Map, Struct};
    // `try_cast` takes ANSI mode's rules for a value, but not for one in another.
    let nested = match mode {
        SparkCastMode::Fail => mode,
        SparkCastMode::Null | SparkCastMode::Legacy => SparkCastMode::Legacy,
    };
    if is_variant_storage_field(to) {
        return from.data_type().is_null() || can_be_variant(from, false);
    }
    if is_variant_storage_field(from) {
        return can_be_variant(to, true);
    }
    match (from.data_type(), to.data_type()) {
        (from, to) if from == to || from.is_null() => true,
        (_, to) if to.is_string() => true,
        (
            List(from) | LargeList(from) | FixedSizeList(from, _),
            List(to) | LargeList(to) | FixedSizeList(to, _),
        ) => can_cast(from, to, nested),
        (Map(from, _), Map(to, _)) => match (from.data_type(), to.data_type()) {
            (Struct(from), Struct(to)) => match (&from[..], &to[..]) {
                ([from_key, from_value], [to_key, to_value]) => {
                    can_cast(from_key, to_key, nested)
                        && can_cast(from_value, to_value, nested)
                        // A key cannot be NULL.
                        && (mode == SparkCastMode::Fail || !may_be_null(from_key, to_key))
                }
                _ => false,
            },
            _ => false,
        },
        (Struct(from), Struct(to)) => {
            from.len() == to.len()
                && from
                    .iter()
                    .zip(to)
                    .all(|(from, to)| can_cast(from, to, nested))
        }
        (from_type, to_type) if from_type.is_nested() || to_type.is_nested() => false,
        _ => can_cast_plain(Kind::of(from), Kind::of(to), mode),
    }
}

/// Whether a VARIANT can have the values of a type. CAST does not turn a struct or a map into one,
/// for which there is `to_variant_object`.
pub(crate) fn can_be_variant(field: &Field, with_objects: bool) -> bool {
    use DataType::{FixedSizeList, LargeList, List, Map, Struct};
    if is_variant_storage_field(field) {
        return true;
    }
    match field.data_type() {
        List(item) | LargeList(item) | FixedSizeList(item, _) => can_be_variant(item, with_objects),
        Struct(fields) => {
            with_objects
                && fields
                    .iter()
                    .all(|field| can_be_variant(field, with_objects))
        }
        Map(entries, _) => match entries.data_type() {
            Struct(entry) => match &entry[..] {
                [key, value] => {
                    with_objects
                        && Kind::of(key) == Kind::String
                        && can_be_variant(value, with_objects)
                }
                _ => false,
            },
            _ => false,
        },
        _ => !matches!(
            Kind::of(field),
            Kind::Null | Kind::DayTime | Kind::YearMonth | Kind::Calendar
        ),
    }
}

fn can_cast_plain(from: Kind, to: Kind, mode: SparkCastMode) -> bool {
    use Kind::*;
    match (from, to) {
        // Leave the types that Spark does not have to Arrow.
        (Other, _) | (_, Other) => true,
        (Null | String, _) | (_, String) => true,
        (from, to) if from == to => true,
        (Boolean, to) if to.is_numeric() => true,
        (from, to) if from.is_numeric() => {
            to.is_numeric()
                || matches!(to, Boolean | Timestamp)
                || from != Float && matches!(to, DayTime | YearMonth)
                || from == Integer && to == Binary && mode == SparkCastMode::Legacy
        }
        (Timestamp, to) if to.is_numeric() => true,
        (Date, Timestamp | TimestampNtz)
        | (Timestamp | TimestampNtz, Date)
        | (Timestamp, TimestampNtz)
        | (TimestampNtz, Timestamp) => true,
        (Time | DayTime | YearMonth, Integer | Decimal) => true,
        (Date, to) if mode == SparkCastMode::Legacy => to == Boolean || to.is_numeric(),
        (Timestamp, Boolean) | (Boolean, Timestamp) => mode == SparkCastMode::Legacy,
        _ => false,
    }
}

/// Whether Spark takes a cast without ANSI mode to give NULL for a value.
fn may_be_null(from: &Field, to: &Field) -> bool {
    use Kind::*;
    if from.data_type() == to.data_type() {
        return false;
    }
    match (Kind::of(from), Kind::of(to)) {
        (Null, _) | (String, Binary | String) | (_, String) => false,
        (String, _) => true,
        (Timestamp, Integer) => !matches!(to.data_type(), DataType::Int64),
        (Float, Timestamp) => true,
        (Timestamp, Date) | (Date, Timestamp) => false,
        (_, Date) | (Date, _) | (_, Calendar) => true,
        (Float | Decimal, Integer) => true,
        (_, Decimal) => match to.data_type() {
            DataType::Decimal128(precision, scale) | DataType::Decimal256(precision, scale) => {
                decimal_cast_can_overflow(from.data_type(), *precision, *scale)
            }
            _ => false,
        },
        _ => false,
    }
}
