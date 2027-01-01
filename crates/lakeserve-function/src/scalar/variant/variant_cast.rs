//! Casts of variants to other types, as Spark's `VariantGet.cast` does them: each value is one of
//! the type that the variant has, and Spark's cast between the two applies.

use std::hash::Hash;
use std::sync::Arc;

use chrono::{DateTime, NaiveDate, NaiveDateTime, Utc};
use datafusion::arrow::array::timezone::Tz;
use datafusion::arrow::array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Float32Array,
    Float64Array, Int64Array, ListArray, MapArray, StringArray, StringBuilder, StructArray,
    TimestampMicrosecondArray, new_null_array,
};
use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer};
use datafusion::arrow::compute::{cast, interleave};
use datafusion::arrow::datatypes::{DataType, Field, TimeUnit};
use datafusion_common::{HashMap, Result, exec_err};
use lakeserve_common::error_condition::condition_message;
use lakeserve_common_datafusion::type_name::spark_sql_type;
use lakeserve_common_datafusion::variant::is_marked_variant_storage_type;
use parquet_variant::Variant;
use parquet_variant_compute::VariantArrayBuilder;

use crate::scalar::spark_cast::{CastContext, SparkCastMode, cast_values};
use crate::scalar::variant::spark_variant_to_json::spark_variant_json;
use crate::scalar::variant::utils::helper::strip_trailing_zeros;

type Values<'m, 'v> = [Option<Variant<'m, 'v>>];

/// A cast of variants to other types.
pub(crate) struct VariantCast {
    /// Whether a value that does not convert is an error rather than NULL.
    pub(crate) strict: bool,
    /// The session's time zone, which a string without one is in.
    pub(crate) timezone: Arc<str>,
}

impl VariantCast {
    /// The values as those of the type of `to`. A NULL and a variant's `null` are NULL.
    pub(crate) fn cast(&self, values: &Values, to: &Field) -> Result<ArrayRef> {
        match to.data_type() {
            data_type if is_marked_variant_storage_type(data_type) => {
                let mut builder = VariantArrayBuilder::new(values.len());
                for value in values {
                    match value {
                        Some(value) => builder.append_variant(value.clone()),
                        None => builder.append_null(),
                    }
                }
                let variants: ArrayRef = Arc::new(StructArray::from(builder.build()));
                Ok(cast(&variants, data_type)?)
            }
            DataType::Struct(fields) => {
                let mut valid = Vec::with_capacity(values.len());
                for value in values {
                    valid.push(matches!(value, Some(Variant::Object(_))));
                    if !matches!(value, Some(Variant::Object(_))) {
                        self.refuse(value.as_ref(), to)?;
                    }
                }
                let columns = fields.iter().map(|field| {
                    let values = values.iter().map(|value| match value {
                        Some(Variant::Object(object)) => object.get(field.name()),
                        _ => None,
                    });
                    self.cast(&values.collect::<Vec<_>>(), field)
                });
                Ok(Arc::new(StructArray::try_new_with_length(
                    fields.clone(),
                    columns.collect::<Result<_>>()?,
                    Some(NullBuffer::from(valid)),
                    values.len(),
                )?))
            }
            DataType::List(field) => {
                let mut elements = vec![];
                let (lengths, nulls) = self.lengths(values, to, |value| match value {
                    Variant::List(list) => {
                        elements.extend(list.iter().map(Some));
                        Some(list.len())
                    }
                    _ => None,
                })?;
                Ok(Arc::new(ListArray::try_new(
                    Arc::clone(field),
                    OffsetBuffer::from_lengths(lengths),
                    self.cast(&elements, field)?,
                    Some(nulls),
                )?))
            }
            DataType::Map(entries, sorted) => {
                let DataType::Struct(fields) = entries.data_type() else {
                    return exec_err!("a map has entries of {}", entries.data_type());
                };
                let mut keys = StringBuilder::new();
                let mut elements = vec![];
                let (lengths, nulls) = self.lengths(values, to, |value| match value {
                    Variant::Object(object) => {
                        for (key, value) in object.iter() {
                            keys.append_value(key);
                            elements.push(Some(value));
                        }
                        Some(object.len())
                    }
                    _ => None,
                })?;
                let keys: ArrayRef = Arc::new(keys.finish());
                let columns = vec![
                    cast(&keys, fields[0].data_type())?,
                    self.cast(&elements, &fields[1])?,
                ];
                Ok(Arc::new(MapArray::try_new(
                    Arc::clone(entries),
                    OffsetBuffer::from_lengths(lengths),
                    StructArray::try_new(fields.clone(), columns, None)?,
                    Some(nulls),
                    *sorted,
                )?))
            }
            _ => self.cast_plain(values, to),
        }
    }

    /// The number of elements of each value, where `length` has one, and which are not NULL.
    fn lengths<'m, 'v>(
        &self,
        values: &Values<'m, 'v>,
        to: &Field,
        mut length: impl FnMut(&Variant<'m, 'v>) -> Option<usize>,
    ) -> Result<(Vec<usize>, NullBuffer)> {
        let lengths = values.iter().map(|value| {
            let length = value.as_ref().and_then(&mut length);
            if length.is_none() {
                self.refuse(value.as_ref(), to)?;
            }
            Ok(length)
        });
        let lengths = lengths.collect::<Result<Vec<_>>>()?;
        Ok((
            lengths.iter().map(|length| length.unwrap_or(0)).collect(),
            lengths.iter().map(Option::is_some).collect(),
        ))
    }

    /// Casts to a type that is not nested. The variants may be of many types, and those of one are
    /// cast together.
    fn cast_plain(&self, values: &Values, to: &Field) -> Result<ArrayRef> {
        let mut kinds = Vec::<(Kind, Vec<&Variant>)>::new();
        let mut kind_of = HashMap::new();
        // The array and the row in it of each value. The first array has the NULL.
        let mut places = Vec::with_capacity(values.len());
        for value in values {
            let kind = value.as_ref().and_then(Kind::new);
            let (Some(kind), Some(value)) = (kind, value) else {
                places.push((0, 0));
                continue;
            };
            let position = *kind_of.entry(kind).or_insert_with(|| {
                kinds.push((kind, vec![]));
                kinds.len() - 1
            });
            places.push((position + 1, kinds[position].1.len()));
            kinds[position].1.push(value);
        }
        let mut arrays = vec![new_null_array(to.data_type(), 1)];
        for (kind, values) in &kinds {
            let array = match self.cast_kind(*kind, values, to)? {
                Some(array) => array,
                None => new_null_array(to.data_type(), values.len()),
            };
            if self.strict && array.null_count() > 0 {
                let refused = (0..array.len()).find(|&row| array.is_null(row));
                self.refuse(refused.map(|row| values[row]), to)?;
            }
            arrays.push(array);
        }
        if let [_, array] = arrays.as_slice()
            && array.len() == values.len()
        {
            return Ok(Arc::clone(array));
        }
        let arrays = arrays
            .iter()
            .map(|array| array.as_ref())
            .collect::<Vec<_>>();
        Ok(interleave(&arrays, &places)?)
    }

    /// Casts variants of one type, unless Spark has no such cast.
    fn cast_kind(&self, kind: Kind, values: &[&Variant], to: &Field) -> Result<Option<ArrayRef>> {
        let to_type = to.data_type();
        if kind == Kind::Text {
            if !to_type.is_string() {
                return Ok(None);
            }
            let timezone = self.timezone.parse::<Tz>()?;
            let texts = values.iter().map(|value| match value {
                Variant::Uuid(uuid) => Ok(uuid.to_string()),
                value => spark_variant_json(value, &timezone),
            });
            let texts: ArrayRef = Arc::new(StringArray::from(texts.collect::<Result<Vec<_>>>()?));
            return Ok(Some(cast(&texts, to_type)?));
        }
        let from = Field::new("value", kind.data_type(&self.timezone), true);
        if !converts(from.data_type(), to_type) {
            return Ok(None);
        }
        let array = kind.values(values, &self.timezone)?;
        // A TIMESTAMP is of the session's time zone, whatever zone labels the values.
        let local = match to_type {
            DataType::Timestamp(unit, Some(_)) => {
                DataType::Timestamp(*unit, Some(Arc::clone(&self.timezone)))
            }
            to_type if to_type.is_string() => DataType::Utf8,
            to_type => to_type.clone(),
        };
        let array = match (kind, &local) {
            // Spark's cast of a number to a TIMESTAMP has the greatest one for those too great.
            (Kind::Long | Kind::Decimal(_), DataType::Timestamp(TimeUnit::Microsecond, zone)) => {
                let micros = values.iter().map(|value| micros_of_seconds(value));
                let micros = micros.collect::<TimestampMicrosecondArray>();
                Arc::new(micros.with_timezone_opt(zone.clone()))
            }
            _ => {
                let to = to.clone().with_data_type(local);
                let context = CastContext {
                    mode: SparkCastMode::Null,
                    timezone: &self.timezone,
                };
                cast_values(&array, &from, &to, context)?
            }
        };
        Ok(Some(cast(&array, to_type)?))
    }

    /// Fails for a value that does not convert, unless it is to be NULL.
    fn refuse(&self, value: Option<&Variant>, to: &Field) -> Result<()> {
        match value {
            None | Some(Variant::Null) => Ok(()),
            Some(_) if !self.strict => Ok(()),
            Some(value) => {
                let json = spark_variant_json(value, &self.timezone.parse::<Tz>()?)?;
                let data_type = format!("\"{}\"", spark_sql_type(to));
                let parameters = [("value", json.as_str()), ("dataType", &data_type)];
                exec_err!("{}", condition_message("INVALID_VARIANT_CAST", &parameters))
            }
        }
    }
}

/// The type of a variant that is not `null`, as Spark reads it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Kind {
    Boolean,
    Long,
    Float,
    Double,
    /// The scale, without the zeros at the end.
    Decimal(u8),
    Date,
    Timestamp,
    TimestampNtz,
    String,
    Binary,
    /// An object, an array or a value of another type, which is only cast to a string.
    Text,
}

impl Kind {
    fn new(variant: &Variant) -> Option<Self> {
        Some(match variant {
            Variant::Null => return None,
            Variant::BooleanTrue | Variant::BooleanFalse => Self::Boolean,
            Variant::Int8(_) | Variant::Int16(_) | Variant::Int32(_) | Variant::Int64(_) => {
                Self::Long
            }
            Variant::Float(_) => Self::Float,
            Variant::Double(_) => Self::Double,
            Variant::Decimal4(_) | Variant::Decimal8(_) | Variant::Decimal16(_) => {
                Self::Decimal(decimal(variant)?.1)
            }
            Variant::Date(_) => Self::Date,
            Variant::TimestampMicros(_) | Variant::TimestampNanos(_) => Self::Timestamp,
            Variant::TimestampNtzMicros(_) | Variant::TimestampNtzNanos(_) => Self::TimestampNtz,
            Variant::String(_) | Variant::ShortString(_) => Self::String,
            Variant::Binary(_) => Self::Binary,
            Variant::Object(_) | Variant::List(_) | Variant::Uuid(_) | Variant::Time(_) => {
                Self::Text
            }
        })
    }

    fn data_type(self, timezone: &Arc<str>) -> DataType {
        match self {
            Self::Boolean => DataType::Boolean,
            Self::Long => DataType::Int64,
            Self::Float => DataType::Float32,
            Self::Double => DataType::Float64,
            Self::Decimal(scale) => DataType::Decimal128(38, scale as i8),
            Self::Date => DataType::Date32,
            Self::Timestamp => {
                DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::clone(timezone)))
            }
            Self::TimestampNtz => DataType::Timestamp(TimeUnit::Microsecond, None),
            Self::String | Self::Text => DataType::Utf8,
            Self::Binary => DataType::Binary,
        }
    }

    /// The array of values that are all of this type.
    fn values(self, values: &[&Variant], timezone: &Arc<str>) -> Result<ArrayRef> {
        let values = values.iter().copied();
        Ok(match self {
            Self::Boolean => Arc::new(values.map(Variant::as_boolean).collect::<BooleanArray>()),
            Self::Long => Arc::new(values.map(long).collect::<Int64Array>()),
            Self::Float => Arc::new(values.map(Variant::as_f32).collect::<Float32Array>()),
            Self::Double => Arc::new(values.map(Variant::as_f64).collect::<Float64Array>()),
            Self::Decimal(scale) => {
                let values = values.map(|value| decimal(value).map(|(value, _)| value));
                let values = values.collect::<Decimal128Array>();
                Arc::new(values.with_precision_and_scale(38, scale as i8)?)
            }
            Self::Date => {
                let days = values.map(|value| match value {
                    Variant::Date(date) => {
                        Some(date.signed_duration_since(NaiveDate::default()).num_days() as i32)
                    }
                    _ => None,
                });
                Arc::new(days.collect::<Date32Array>())
            }
            Self::Timestamp => {
                let micros = values.map(|value| match value {
                    Variant::TimestampMicros(value) | Variant::TimestampNanos(value) => {
                        Some(DateTime::<Utc>::timestamp_micros(value))
                    }
                    _ => None,
                });
                let micros = micros.collect::<TimestampMicrosecondArray>();
                Arc::new(micros.with_timezone(Arc::clone(timezone)))
            }
            Self::TimestampNtz => {
                let micros = values.map(|value| match value {
                    Variant::TimestampNtzMicros(value) | Variant::TimestampNtzNanos(value) => {
                        Some(NaiveDateTime::and_utc(value).timestamp_micros())
                    }
                    _ => None,
                });
                Arc::new(micros.collect::<TimestampMicrosecondArray>())
            }
            Self::String => Arc::new(values.map(Variant::as_string).collect::<StringArray>()),
            Self::Binary => Arc::new(values.map(Variant::as_u8_slice).collect::<BinaryArray>()),
            Self::Text => return exec_err!("a variant's text is only cast to a string"),
        })
    }
}

fn long(variant: &Variant) -> Option<i64> {
    match variant {
        Variant::Int8(value) => Some(i64::from(*value)),
        Variant::Int16(value) => Some(i64::from(*value)),
        Variant::Int32(value) => Some(i64::from(*value)),
        Variant::Int64(value) => Some(*value),
        _ => None,
    }
}

/// The unscaled value and the scale of a decimal, without the zeros at its end.
fn decimal(variant: &Variant) -> Option<(i128, u8)> {
    let (integer, scale) = match variant {
        Variant::Decimal4(value) => (i128::from(value.integer()), value.scale()),
        Variant::Decimal8(value) => (i128::from(value.integer()), value.scale()),
        Variant::Decimal16(value) => (value.integer(), value.scale()),
        _ => return None,
    };
    Some(strip_trailing_zeros(integer, scale))
}

/// The microseconds of an integer or a decimal that counts seconds, if they fit.
fn micros_of_seconds(variant: &Variant) -> Option<i64> {
    const MICROS: i64 = 1_000_000;
    match decimal(variant) {
        Some((integer, scale)) => {
            let micros = integer.checked_mul(i128::from(MICROS))?;
            i64::try_from(micros / 10_i128.checked_pow(u32::from(scale))?).ok()
        }
        None => long(variant)?.checked_mul(MICROS),
    }
}

/// Whether Spark's `Cast.canAnsiCast` holds for the type of a variant, and a type to cast it to.
fn converts(from: &DataType, to: &DataType) -> bool {
    use DataType::*;
    let is_number = to.is_numeric();
    let is_date_or_time = matches!(to, Date32 | Timestamp(..));
    to.is_string()
        || match from {
            Boolean => is_number || *to == Boolean,
            Int64 | Float32 | Float64 | Decimal128(..) => {
                is_number || matches!(to, Boolean | Timestamp(_, Some(_)))
            }
            Utf8 => is_number || is_date_or_time || matches!(to, Boolean | Binary),
            Date32 => is_date_or_time,
            Timestamp(_, Some(_)) => is_number || is_date_or_time,
            Timestamp(_, None) => is_date_or_time,
            Binary => *to == Binary,
            _ => false,
        }
}
