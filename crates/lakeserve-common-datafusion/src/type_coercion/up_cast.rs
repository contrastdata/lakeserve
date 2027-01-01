//! The casts that keep every value as it is, or nearly so (Spark's `UpCastRule`).

use datafusion::arrow::datatypes::{DataType, Field, Fields};

use crate::type_name::is_same_spark_type;

/// Whether each value of the type of `from` has one of the type of `to` that stands for it. A
/// long may lose digits to a floating-point type, as in Spark.
pub fn can_up_cast(from: &Field, to: &Field) -> bool {
    use DataType::*;
    if is_same_spark_type(from, to) {
        return true;
    }
    let entries = |field: &Field| match field.data_type() {
        Struct(entries) => Some(entries.clone()),
        _ => None,
    };
    let all = |from: &Fields, to: &Fields, names: bool| {
        from.len() == to.len()
            && from.iter().zip(to).all(|(from, to)| {
                (!names || from.name() == to.name())
                    && (!from.is_nullable() || to.is_nullable())
                    && can_up_cast(from, to)
            })
    };
    match (from.data_type(), to.data_type()) {
        (Null, _) => true,
        (
            List(from) | LargeList(from) | FixedSizeList(from, _),
            List(to) | LargeList(to) | FixedSizeList(to, _),
        ) => (!from.is_nullable() || to.is_nullable()) && can_up_cast(from, to),
        (Map(from, _), Map(to, _)) => entries(from)
            .zip(entries(to))
            .is_some_and(|(from, to)| all(&from, &to, false)),
        (Struct(from), Struct(to)) => all(from, to, true),
        (List(_) | LargeList(_) | FixedSizeList(..) | Map(..) | Struct(_), _) => false,
        (_, Utf8 | LargeUtf8 | Utf8View) => true,
        (Date32, Timestamp(..)) => true,
        (Timestamp(from, _), Timestamp(to, _)) => from == to,
        (from, to) => match (decimal(from), decimal(to)) {
            (Some((p1, s1)), Some((p2, s2))) => p2 - s2 >= p1 - s1 && s2 >= s1,
            (Some((precision, scale)), None) => {
                scale == 0 && digits(to).is_some_and(|d| precision < d)
            }
            (None, Some((precision, scale))) => {
                digits(from).is_some_and(|d| precision - scale >= d)
            }
            (None, None) => rank(from).zip(rank(to)).is_some_and(|(a, b)| a < b),
        },
    }
}

fn decimal(data_type: &DataType) -> Option<(i16, i16)> {
    match data_type {
        DataType::Decimal32(precision, scale)
        | DataType::Decimal64(precision, scale)
        | DataType::Decimal128(precision, scale)
        | DataType::Decimal256(precision, scale) => {
            Some((i16::from(*precision), i16::from(*scale)))
        }
        _ => None,
    }
}

/// The digits that Spark gives the decimal of an integer type.
fn digits(data_type: &DataType) -> Option<i16> {
    match data_type {
        DataType::Int8 => Some(3),
        DataType::Int16 => Some(5),
        DataType::Int32 => Some(10),
        DataType::Int64 => Some(20),
        _ => None,
    }
}

fn rank(data_type: &DataType) -> Option<u8> {
    match data_type {
        DataType::Int8 => Some(0),
        DataType::Int16 => Some(1),
        DataType::Int32 => Some(2),
        DataType::Int64 => Some(3),
        DataType::Float32 => Some(4),
        DataType::Float64 => Some(5),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::datatypes::TimeUnit;

    use super::*;

    #[test]
    fn up_casts_are_those_of_spark() {
        use DataType::*;
        let list = |item| List(Field::new("item", item, true).into());
        let named = |name: &str, item| Struct(vec![Field::new(name, item, true)].into());
        let zoned = Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
        let naive = Timestamp(TimeUnit::Microsecond, None);
        for (from, to, expected) in [
            (Int8, Int16, true),
            (Int64, Float32, true),
            (Int64, Int32, false),
            (Float64, Float32, false),
            (Utf8, Int32, false),
            (Binary, Utf8, true),
            (Boolean, Utf8, true),
            (Boolean, Int32, false),
            (Null, Int32, true),
            (Date32, zoned.clone(), true),
            (zoned.clone(), naive.clone(), true),
            (naive.clone(), Date32, false),
            (Int32, Decimal128(12, 2), true),
            (Int32, Decimal128(10, 2), false),
            (Decimal128(9, 0), Int32, true),
            (Decimal128(10, 0), Int32, false),
            (Decimal128(4, 2), Float64, false),
            (Decimal128(10, 2), Decimal128(14, 2), true),
            (Decimal128(10, 2), Decimal128(10, 3), false),
            (list(Int32), list(Int64), true),
            (list(Int64), list(Int32), false),
            (list(Int32), Utf8, false),
            (named("a", Int32), named("a", Int64), true),
            (named("a", Int32), named("b", Int32), false),
        ] {
            let field = |data_type: &DataType| Field::new("x", data_type.clone(), true);
            let actual = can_up_cast(&field(&from), &field(&to));
            assert_eq!(actual, expected, "{from} to {to}");
        }
    }
}
