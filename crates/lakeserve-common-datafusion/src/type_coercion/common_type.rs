//! The type that Spark gives values of different types that become the values of one column or
//! array, or the results of one expression: those of `coalesce`, `CASE`, `array`, `map`, `UNION`
//! and others.
//! <https://github.com/apache/spark/blob/v4.1.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/analysis/AnsiTypeCoercion.scala>
//! <https://github.com/apache/spark/blob/v4.1.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/analysis/TypeCoercion.scala>

use std::sync::Arc;

use datafusion::arrow::datatypes::{
    DECIMAL128_MAX_PRECISION, DataType, Field, FieldRef, Fields, IntervalUnit, TimeUnit,
};
use lakeserve_common::spec::{SPARK_INTERVAL_METADATA_KEY, SparkIntervalMetadata};

use crate::variant::is_variant_storage_field;

/// How Spark finds the common type of values in a session.
#[derive(Debug, Clone, Copy)]
pub struct CommonType<'a> {
    pub ansi_mode: bool,
    /// Whether the names of the fields of structs are the same only in the same case.
    pub case_sensitive: bool,
    /// The label of the TIMESTAMP values.
    pub session_timezone: &'a Arc<str>,
    /// Whether a string has a type in common with a value that is not one.
    pub with_strings: bool,
    /// Whether a DECIMAL has a type in common with another number only if that is the DECIMAL, as
    /// for a value that is put in an array (Spark's `findTightestCommonType`).
    pub with_same_decimal: bool,
}

impl CommonType<'_> {
    /// The common type of values of the types of `fields`, or None if Spark refuses them. The
    /// metadata tells the units of intervals. A struct takes the names of the first.
    pub fn of<'f>(&self, fields: impl IntoIterator<Item = &'f Field>) -> Option<Field> {
        let mut fields = fields.into_iter().collect::<Vec<_>>();
        if !self.ansi_mode {
            // The order matters, as a BOOLEAN has no type in common with a string.
            fields.sort_by_key(|field| !has_strings(field.data_type()));
        }
        let (first, others) = fields.split_first()?;
        others.iter().try_fold((*first).clone(), |common, other| {
            self.of_two(&common, other)
        })
    }

    fn of_two(&self, left: &Field, right: &Field) -> Option<Field> {
        let nullable = left.is_nullable() || right.is_nullable();
        if left.data_type().is_null() {
            return Some(right.clone().with_nullable(true));
        }
        if right.data_type().is_null() {
            return Some(left.clone().with_nullable(true));
        }
        if is_variant_storage_field(left) != is_variant_storage_field(right) {
            return None;
        }
        let same_type = left.data_type() == right.data_type();
        if same_type && left.metadata() == right.metadata() {
            let left = left.clone().with_nullable(nullable);
            return Some(self.in_session(left));
        }
        let data_type = match (left.data_type(), right.data_type()) {
            (data_type, _) if is_variant_storage_field(left) => data_type.clone(),
            (DataType::Dictionary(_, values), _) => {
                return self.of_two(&with_type(left, values.as_ref().clone()), right);
            }
            (_, DataType::Dictionary(_, values)) => {
                return self.of_two(left, &with_type(right, values.as_ref().clone()));
            }
            (DataType::Struct(left), DataType::Struct(right)) => {
                DataType::Struct(self.of_structs(left, right)?)
            }
            (DataType::Map(left, sorted), DataType::Map(right, _)) => {
                DataType::Map(self.of_entries(left, right)?, *sorted)
            }
            (left, right) if let Some((left, right)) = elements(left).zip(elements(right)) => {
                DataType::List(Arc::new(self.of_nested(left, right)?))
            }
            (left, right) => self.of_values(left, right)?,
        };
        let mut metadata = left.metadata().clone();
        if left.metadata() != right.metadata() {
            // Another meaning than that of the units of intervals is not that of both.
            metadata.clear();
            if let Some(units) = common_units(left, right) {
                metadata.insert(SPARK_INTERVAL_METADATA_KEY.to_string(), units);
            }
        }
        Some(Field::new(left.name(), data_type, nullable).with_metadata(metadata))
    }

    /// The common type of values in a nested one, which can be NULL where a cast can give NULL.
    fn of_nested(&self, left: &Field, right: &Field) -> Option<Field> {
        let common = self.of_two(left, right)?;
        let nullable = [left, right]
            .iter()
            .any(|field| can_become_null(field.data_type(), common.data_type()));
        let nullable = nullable || common.is_nullable();
        Some(common.with_nullable(nullable))
    }

    fn of_structs(&self, left: &Fields, right: &Fields) -> Option<Fields> {
        if left.len() != right.len() {
            return None;
        }
        let same_name = |left: &Field, right: &Field| {
            if self.case_sensitive {
                left.name() == right.name()
            } else {
                left.name().to_lowercase() == right.name().to_lowercase()
            }
        };
        left.iter()
            .zip(right)
            .map(|(left, right)| {
                let field = same_name(left, right).then(|| self.of_nested(left, right));
                field.flatten().map(Arc::new)
            })
            .collect()
    }

    fn of_entries(&self, left: &FieldRef, right: &FieldRef) -> Option<FieldRef> {
        let (DataType::Struct(entry), DataType::Struct(other)) =
            (left.data_type(), right.data_type())
        else {
            return None;
        };
        let ([key, value], [other_key, other_value]) = (entry.as_ref(), other.as_ref()) else {
            return None;
        };
        let common_key = self.of_two(key, other_key)?;
        // A key cannot be NULL.
        if [key, other_key]
            .iter()
            .any(|key| can_become_null(key.data_type(), common_key.data_type()))
        {
            return None;
        }
        let common_value = self.of_nested(value, other_value)?;
        let entry = DataType::Struct(Fields::from(vec![
            common_key.with_nullable(false),
            common_value,
        ]));
        Some(Arc::new(with_type(left, entry)))
    }

    /// The common type of two types that are not nested.
    fn of_values(&self, left: &DataType, right: &DataType) -> Option<DataType> {
        match (left, right) {
            (left, right) if left.is_string() && right.is_string() => Some(widest_of(
                left,
                right,
                [DataType::Utf8View, DataType::LargeUtf8, DataType::Utf8],
            )),
            (left, right) if is_binary(left) && is_binary(right) => Some(widest_of(
                left,
                right,
                [
                    DataType::BinaryView,
                    DataType::LargeBinary,
                    DataType::Binary,
                ],
            )),
            (string, other) | (other, string) if string.is_string() => {
                self.with_strings.then(|| self.of_string(string, other))?
            }
            (left, right) if left.is_numeric() && right.is_numeric() => {
                self.of_numbers(left, right)
            }
            (DataType::Timestamp(..) | DataType::Date32 | DataType::Date64, right)
                if matches!(
                    right,
                    DataType::Timestamp(..) | DataType::Date32 | DataType::Date64
                ) =>
            {
                Some(self.of_times(left, right))
            }
            (
                DataType::Time32(_) | DataType::Time64(_),
                DataType::Time32(_) | DataType::Time64(_),
            ) => Some(DataType::Time64(TimeUnit::Microsecond)),
            (DataType::Duration(_), DataType::Duration(_)) => {
                Some(DataType::Duration(TimeUnit::Microsecond))
            }
            (left, right) => (left == right).then(|| left.clone()),
        }
    }

    fn of_string(&self, string: &DataType, other: &DataType) -> Option<DataType> {
        let is_interval = matches!(
            other,
            DataType::Duration(_) | DataType::Interval(IntervalUnit::YearMonth)
        );
        if !self.ansi_mode {
            let has_text = is_interval || other.is_numeric() || is_time(other);
            return has_text.then(|| string.clone());
        }
        match other {
            other if other.is_integer() => Some(DataType::Int64),
            other if other.is_numeric() => Some(DataType::Float64),
            other if is_time(other) => Some(self.of_times(other, other)),
            DataType::Boolean => Some(DataType::Boolean),
            other if is_binary(other) => Some(other.clone()),
            _ => None,
        }
    }

    fn of_numbers(&self, left: &DataType, right: &DataType) -> Option<DataType> {
        if let (Some(left), Some(right)) = (width(left), width(right)) {
            let (widest, narrowest) = if left.0 >= right.0 {
                (left, right)
            } else {
                (right, left)
            };
            // FLOAT does not hold every integer.
            return if self.ansi_mode && widest.1 == DataType::Float32 && widest != narrowest {
                Some(DataType::Float64)
            } else {
                Some(widest.1)
            };
        }
        if self.with_same_decimal {
            return tightest_decimal(left, right);
        }
        if left.is_floating() || right.is_floating() {
            return Some(DataType::Float64);
        }
        let (left, right) = (as_decimal(left)?, as_decimal(right)?);
        let scale = left.1.max(right.1);
        let integer_digits =
            (i16::from(left.0) - i16::from(left.1)).max(i16::from(right.0) - i16::from(right.1));
        let precision = integer_digits + i16::from(scale);
        // The digits that do not fit are those of the fraction.
        let excess = (precision - i16::from(DECIMAL128_MAX_PRECISION)).max(0);
        let scale = (i16::from(scale) - excess).max(0);
        Some(DataType::Decimal128(
            u8::try_from(precision - excess).ok()?,
            i8::try_from(scale).ok()?,
        ))
    }

    /// The common type of dates, timestamps and times.
    fn of_times(&self, left: &DataType, right: &DataType) -> DataType {
        let types = [left, right];
        let is_zoned = |x: &&DataType| matches!(x, DataType::Timestamp(_, Some(_)));
        if types.iter().any(is_zoned) {
            let timezone = Some(Arc::clone(self.session_timezone));
            DataType::Timestamp(TimeUnit::Microsecond, timezone)
        } else if types.iter().any(|x| matches!(x, DataType::Timestamp(..))) {
            DataType::Timestamp(TimeUnit::Microsecond, None)
        } else if matches!(left, DataType::Time32(_) | DataType::Time64(_)) {
            DataType::Time64(TimeUnit::Microsecond)
        } else {
            DataType::Date32
        }
    }

    /// The type with TIMESTAMP values that have the label of the session.
    fn in_session(&self, field: Field) -> Field {
        match field.data_type() {
            zoned @ DataType::Timestamp(_, Some(_)) => {
                let data_type = self.of_times(zoned, zoned);
                field.with_data_type(data_type)
            }
            _ => field,
        }
    }
}

fn with_type(field: &Field, data_type: DataType) -> Field {
    field.clone().with_data_type(data_type)
}

fn elements(data_type: &DataType) -> Option<&Field> {
    match data_type {
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::ListView(field)
        | DataType::LargeListView(field)
        | DataType::FixedSizeList(field, _) => Some(field),
        _ => None,
    }
}

/// The one of a DECIMAL and an integer or an equal DECIMAL that holds the values of both.
fn tightest_decimal(left: &DataType, right: &DataType) -> Option<DataType> {
    let (decimal, other) = if left.is_decimal() {
        (left, right)
    } else {
        (right, left)
    };
    let (precision, scale) = as_decimal(decimal)?;
    let holds_other = if other.is_integer() {
        let (digits, _) = as_decimal(other)?;
        scale >= 0 && i16::from(precision) - i16::from(scale) >= i16::from(digits)
    } else {
        as_decimal(other)? == (precision, scale)
    };
    holds_other.then_some(DataType::Decimal128(precision, scale))
}

/// Whether Spark moves a type to the front to widen it with strings.
fn has_strings(data_type: &DataType) -> bool {
    match elements(data_type) {
        Some(field) => has_strings(field.data_type()),
        None => data_type.is_string(),
    }
}

fn is_binary(data_type: &DataType) -> bool {
    data_type.is_binary() || matches!(data_type, DataType::FixedSizeBinary(_))
}

fn is_time(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Date32
            | DataType::Date64
            | DataType::Timestamp(..)
            | DataType::Time32(_)
            | DataType::Time64(_)
    )
}

/// The first of `types` that one of two types is, or else the last.
fn widest_of(left: &DataType, right: &DataType, types: [DataType; 3]) -> DataType {
    let [first, second, last] = types;
    [first, second]
        .into_iter()
        .find(|data_type| data_type == left || data_type == right)
        .unwrap_or(last)
}

/// The place of a type among those of which each holds, about, the values of those before it.
/// Spark has no unsigned integers, and reads one as the next wider type.
fn width(data_type: &DataType) -> Option<(u8, DataType)> {
    match data_type {
        DataType::Int8 => Some((0, DataType::Int8)),
        DataType::Int16 | DataType::UInt8 => Some((1, DataType::Int16)),
        DataType::Int32 | DataType::UInt16 => Some((2, DataType::Int32)),
        DataType::Int64 | DataType::UInt32 => Some((3, DataType::Int64)),
        DataType::Float16 | DataType::Float32 => Some((4, DataType::Float32)),
        DataType::Float64 => Some((5, DataType::Float64)),
        _ => None,
    }
}

/// The precision and scale of the DECIMAL that holds the values of a type.
fn as_decimal(data_type: &DataType) -> Option<(u8, i8)> {
    match data_type {
        DataType::Decimal32(precision, scale)
        | DataType::Decimal64(precision, scale)
        | DataType::Decimal128(precision, scale)
        | DataType::Decimal256(precision, scale) => Some((*precision, *scale)),
        DataType::Int8 => Some((3, 0)),
        DataType::Int16 | DataType::UInt8 => Some((5, 0)),
        DataType::Int32 | DataType::UInt16 => Some((10, 0)),
        DataType::Int64 | DataType::UInt32 | DataType::UInt64 => Some((20, 0)),
        _ => None,
    }
}

/// Whether Spark takes a cast to give NULL for some value.
fn can_become_null(from: &DataType, to: &DataType) -> bool {
    match (from, to) {
        (from, to) if from == to || is_binary(to) => false,
        (from, to) if from.is_string() => !to.is_string(),
        // Of the types that a DATE widens to, only TIMESTAMP depends on the time zone.
        (DataType::Date32 | DataType::Date64, DataType::Timestamp(_, Some(_))) => true,
        _ => false,
    }
}

/// The units that hold those of two intervals.
fn common_units(left: &Field, right: &Field) -> Option<String> {
    let units = |field: &Field| {
        let json = field.metadata().get(SPARK_INTERVAL_METADATA_KEY)?;
        SparkIntervalMetadata::from_json(json).ok()
    };
    let units = match (units(left)?, units(right)?) {
        (
            SparkIntervalMetadata::DayTime {
                start_field,
                end_field,
            },
            SparkIntervalMetadata::DayTime {
                start_field: start,
                end_field: end,
            },
        ) => SparkIntervalMetadata::DayTime {
            start_field: start_field.min(start),
            end_field: end_field.max(end),
        },
        (
            SparkIntervalMetadata::YearMonth {
                start_field,
                end_field,
            },
            SparkIntervalMetadata::YearMonth {
                start_field: start,
                end_field: end,
            },
        ) => SparkIntervalMetadata::YearMonth {
            start_field: start_field.min(start),
            end_field: end_field.max(end),
        },
        _ => return None,
    };
    units.to_json().ok()
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::collections::HashMap;

    use lakeserve_common::spec::DayTimeIntervalField;

    use super::*;

    fn zone() -> Arc<str> {
        Arc::from("America/New_York")
    }

    fn common(ansi_mode: bool, with_strings: bool, types: &[DataType]) -> Option<DataType> {
        let common = CommonType {
            ansi_mode,
            case_sensitive: false,
            session_timezone: &zone(),
            with_strings,
            with_same_decimal: false,
        };
        let fields: Vec<_> = types
            .iter()
            .map(|data_type| Field::new("x", data_type.clone(), false))
            .collect();
        common.of(&fields).map(|field| field.data_type().clone())
    }

    fn list(data_type: DataType) -> DataType {
        DataType::List(Arc::new(Field::new_list_field(data_type, true)))
    }

    #[test]
    fn numbers_widen_to_a_type_that_holds_both() {
        use DataType::*;
        for (types, plain, ansi) in [
            ([Int8, Int64], Int64, Int64),
            ([Int64, Float32], Float32, Float64),
            ([Float32, Float64], Float64, Float64),
            ([Float32, Float32], Float32, Float32),
            ([Decimal128(5, 3), Float32], Float64, Float64),
            (
                [Decimal128(5, 3), Int32],
                Decimal128(13, 3),
                Decimal128(13, 3),
            ),
            (
                [Decimal128(5, 3), Decimal128(10, 1)],
                Decimal128(12, 3),
                Decimal128(12, 3),
            ),
            // The digits of the integer stay.
            (
                [Decimal128(38, 0), Decimal128(38, 18)],
                Decimal128(38, 0),
                Decimal128(38, 0),
            ),
            (
                [Decimal128(38, 10), Decimal128(20, 15)],
                Decimal128(38, 10),
                Decimal128(38, 10),
            ),
        ] {
            assert_eq!(common(false, true, &types), Some(plain), "{types:?}");
            assert_eq!(common(true, true, &types), Some(ansi), "{types:?} in ANSI");
        }
    }

    #[test]
    fn a_string_takes_the_other_type_only_in_ansi_mode() {
        use DataType::*;
        let timestamp = Timestamp(TimeUnit::Microsecond, Some(zone()));
        for (other, plain, ansi) in [
            (Int8, Some(Utf8), Some(Int64)),
            (Decimal128(5, 3), Some(Utf8), Some(Float64)),
            (Date32, Some(Utf8), Some(Date32)),
            (timestamp.clone(), Some(Utf8), Some(timestamp)),
            (Boolean, None, Some(Boolean)),
            (Binary, None, Some(Binary)),
            (Duration(TimeUnit::Microsecond), Some(Utf8), None),
            (list(Int32), None, None),
        ] {
            for types in [[Utf8, other.clone()], [other.clone(), Utf8]] {
                assert_eq!(common(false, true, &types), plain, "{types:?}");
                assert_eq!(common(true, true, &types), ansi, "{types:?} in ANSI");
                assert_eq!(common(false, false, &types), None, "{types:?}");
                assert_eq!(common(true, false, &types), None, "{types:?}");
            }
        }
    }

    #[test]
    fn strings_come_first_without_ansi_mode() {
        use DataType::*;
        let types = [Int32, Date32, Utf8];
        assert_eq!(common(false, true, &types), Some(Utf8));
        assert_eq!(common(true, true, &types), None);
        let types = [list(Int32), list(Date32), list(Utf8)];
        assert_eq!(common(false, true, &types), Some(list(Utf8)));
    }

    #[test]
    fn nested_types_widen_what_is_in_them() {
        use DataType::*;
        assert_eq!(
            common(false, true, &[list(Int32), list(Int64)]),
            Some(list(Int64))
        );
        assert_eq!(common(false, true, &[list(Int32), list(Boolean)]), None);
        let structure =
            |name: &str, data_type| Struct(Fields::from(vec![Field::new(name, data_type, false)]));
        assert_eq!(
            common(
                false,
                true,
                &[structure("A", Int32), structure("a", Float64)]
            ),
            Some(structure("A", Float64))
        );
        assert_eq!(
            common(false, true, &[structure("a", Int32), structure("b", Int32)]),
            None
        );
        // The field of the string can be NULL, as a cast of it can give NULL.
        assert_eq!(
            common(true, true, &[structure("a", Int32), structure("a", Utf8)]),
            Some(Struct(Fields::from(vec![Field::new("a", Int64, true)])))
        );
    }

    #[test]
    fn the_tightest_type_is_a_decimal_only_if_one_is() {
        use DataType::{Decimal128, Float32, Float64, Int8, Int64};
        let common = |left: DataType, right: DataType| {
            let common = CommonType {
                ansi_mode: false,
                case_sensitive: false,
                session_timezone: &zone(),
                with_strings: false,
                with_same_decimal: true,
            };
            let fields = [left, right].map(|data_type| Field::new("x", data_type, false));
            common.of(&fields).map(|field| field.data_type().clone())
        };
        assert_eq!(common(Int64, Float32), Some(Float32));
        assert_eq!(common(Float32, Float64), Some(Float64));
        assert_eq!(common(Int8, Decimal128(5, 2)), Some(Decimal128(5, 2)));
        assert_eq!(common(Decimal128(5, 3), Int8), None);
        assert_eq!(common(Decimal128(5, 3), Float64), None);
        assert_eq!(common(Decimal128(5, 3), Decimal128(6, 3)), None);
    }

    #[test]
    fn intervals_have_the_units_of_both() {
        let interval = |start_field, end_field| {
            let units = SparkIntervalMetadata::DayTime {
                start_field,
                end_field,
            };
            Field::new("x", DataType::Duration(TimeUnit::Microsecond), false).with_metadata(
                HashMap::from([(
                    SPARK_INTERVAL_METADATA_KEY.to_string(),
                    units.to_json().unwrap(),
                )]),
            )
        };
        use DayTimeIntervalField::{Day, Hour, Minute};
        let common = CommonType {
            ansi_mode: true,
            case_sensitive: false,
            session_timezone: &zone(),
            with_strings: true,
            with_same_decimal: false,
        };
        let fields = [interval(Hour, Minute), interval(Day, Day)];
        assert_eq!(common.of(&fields), Some(interval(Day, Minute)));
        let null = Field::new("x", DataType::Null, true);
        let day = interval(Day, Day);
        assert_eq!(common.of([&null, &day]), Some(day.with_nullable(true)));
    }
}
