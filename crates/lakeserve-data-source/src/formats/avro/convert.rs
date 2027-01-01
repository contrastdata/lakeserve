//! Changes the values that Avro's decoder returns to those of Spark's types, and back.

use std::sync::Arc;

use arrow_avro::schema::AVRO_ENUM_SYMBOLS_METADATA_KEY;
use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, DictionaryArray, Int32Array, ListArray, MapArray, StringArray,
    StructArray, TimestampMillisecondArray, UInt32Array, UnionArray, new_null_array,
};
use datafusion::arrow::compute::{CastOptions, cast_with_options, interleave, take};
use datafusion::arrow::datatypes::{
    DataType, DurationMicrosecondType, Field, Fields, Int32Type, Int64Type, IntervalUnit,
    IntervalYearMonthType, TimeUnit, TimestampMicrosecondType,
};
use datafusion_common::{Result, exec_datafusion_err, exec_err, plan_err};
use lakeserve_common_datafusion::type_name::spark_sql_type;

/// How the fields of a file's records are found for columns.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Matching {
    Name,
    Position,
}

impl Matching {
    /// The index of each of `columns` in `fields`, or None for one that a file lacks.
    pub fn find(self, fields: &Fields, columns: &Fields) -> Result<Vec<Option<usize>>> {
        if self == Self::Position {
            return Ok((0..columns.len())
                .map(|index| Some(index).filter(|index| *index < fields.len()))
                .collect());
        }
        let find = |column: &Arc<Field>| {
            let name = column.name();
            if let Some((index, _)) = fields.find(name) {
                return Ok(Some(index));
            }
            let alike = |field: &Arc<Field>| field.name().to_lowercase() == name.to_lowercase();
            let mut found = (0..fields.len()).filter(|index| alike(&fields[*index]));
            match (found.next(), found.next()) {
                (_, Some(_)) => plan_err!("`{name}` may be several fields of an Avro schema"),
                (first, None) => Ok(first),
            }
        };
        columns.iter().map(find).collect()
    }
}

fn is_text(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    )
}

fn is_binary(data_type: &DataType) -> bool {
    use DataType::*;
    matches!(data_type, Binary | LargeBinary | BinaryView)
}

/// Whether the values of a file may be read as those of another type.
fn changes(from: &DataType, to: &DataType) -> bool {
    use DataType::*;
    match (from, to) {
        (Null, _) => true,
        // What the encoder takes for a field of a given schema.
        (Int8 | Int16, Int32) | (Interval(IntervalUnit::YearMonth), Int32) => true,
        (Duration(_), Int64) => true,
        (from, Dictionary(..)) => is_text(from),
        (from, FixedSizeBinary(_)) => is_binary(from),
        (Int32, Int8 | Int16 | Int64 | Float64 | Date32) => true,
        (Int64, Timestamp(_, Some(_))) => true,
        (Float32, Float64) => true,
        (Date32, Int32 | Int64 | Timestamp(_, None)) => true,
        (Timestamp(..), Int64) => true,
        (Timestamp(_, from), Timestamp(_, to)) => from.is_some() == to.is_some(),
        (Duration(_), Duration(_)) => true,
        (Decimal128(precision, scale), Decimal128(to_precision, to_scale)) => {
            i16::from(*to_precision) - i16::from(*to_scale)
                >= i16::from(*precision) - i16::from(*scale)
        }
        (from, to) => {
            from == to || (is_text(from) && is_text(to)) || (is_binary(from) && is_binary(to))
        }
    }
}

/// Changes the values of a file's field, whose type in Spark is that of `from`, to the type of the
/// column `to`.
pub struct Converter {
    pub matching: Matching,
}

impl Converter {
    /// Refuses a column whose type Spark doesn't read the values of a file's field as.
    pub fn check(&self, from: &Field, to: &Field, path: &str) -> Result<()> {
        use DataType::*;
        match (from.data_type(), to.data_type()) {
            (List(from), List(to)) => self.check(from, to, &format!("{path}.element")),
            (Map(from, _), Map(to, _)) => self.check(from, to, path),
            (Struct(from), Struct(to)) => {
                for (found, to) in self.matching.find(from, to)?.iter().zip(to) {
                    if let Some(index) = found {
                        self.check(&from[*index], to, &format!("{path}.{}", to.name()))?;
                    }
                }
                Ok(())
            }
            (from_type, to_type) if changes(from_type, to_type) => Ok(()),
            _ => plan_err!(
                "[AVRO_INCOMPATIBLE_READ_TYPE] Cannot convert Avro {path} to SQL {path} because \
                 the original encoded data type is {}, however you're trying to read the field as \
                 {}, which would lead to an incorrect answer.",
                spark_sql_type(from),
                spark_sql_type(to)
            ),
        }
    }

    /// Changes the values of a field of the type `from`, as the decoder returns them, or those of
    /// a column to what the encoder takes for a field.
    pub fn convert(&self, array: &ArrayRef, from: &Field, to: &Field) -> Result<ArrayRef> {
        use DataType::*;
        let to_type = to.data_type();
        if let Some(symbols) = to.metadata().get(AVRO_ENUM_SYMBOLS_METADATA_KEY) {
            return enumerated(array, symbols);
        }
        if array.data_type() == to_type && !to_type.is_nested() {
            return Ok(Arc::clone(array));
        }
        if let Some(union) = array.as_any().downcast_ref::<UnionArray>() {
            return self.convert(&self.union(union, from)?, from, to);
        }
        let converted: ArrayRef = match (array.data_type(), from.data_type(), to_type) {
            (List(_), List(from), List(item)) => {
                let list = array.as_list::<i32>();
                let values = self.convert(list.values(), from, item)?;
                let offsets = list.offsets().clone();
                let nulls = list.nulls().cloned();
                Arc::new(ListArray::try_new(
                    Arc::clone(item),
                    offsets,
                    values,
                    nulls,
                )?)
            }
            (Map(..), Map(from, _), Map(entries, sorted)) => {
                let map = array.as_map();
                let values: ArrayRef = Arc::new(map.entries().clone());
                // A map has its keys and values in places, whatever their names.
                let places = Self {
                    matching: Matching::Position,
                };
                let (Struct(from), Struct(to)) = (from.data_type(), entries.data_type()) else {
                    return exec_err!("a map without entries");
                };
                let values = self.fields(values.as_struct(), from, to, places.matching)?;
                let offsets = map.offsets().clone();
                let nulls = map.nulls().cloned();
                let map = MapArray::try_new(Arc::clone(entries), offsets, values, nulls, *sorted)?;
                Arc::new(map)
            }
            (Struct(_), Struct(from), Struct(to)) => {
                Arc::new(self.fields(array.as_struct(), from, to, self.matching)?)
            }
            (Int32, Interval(IntervalUnit::YearMonth), _) => {
                let months = array.as_primitive::<Int32Type>();
                Arc::new(months.reinterpret_cast::<IntervalYearMonthType>())
            }
            (Int64, Duration(_), _) => {
                let duration = array.as_primitive::<Int64Type>();
                Arc::new(duration.reinterpret_cast::<DurationMicrosecondType>())
            }
            (Int64, _, Timestamp(TimeUnit::Microsecond, zone)) => {
                let timestamps = array.as_primitive::<Int64Type>();
                let timestamps = timestamps.reinterpret_cast::<TimestampMicrosecondType>();
                Arc::new(timestamps.with_timezone_opt(zone.clone()))
            }
            (Interval(IntervalUnit::YearMonth), _, Int32) => {
                let months = array.as_primitive::<IntervalYearMonthType>();
                Arc::new(months.reinterpret_cast::<Int32Type>())
            }
            (Timestamp(TimeUnit::Microsecond, _), _, Timestamp(TimeUnit::Millisecond, zone)) => {
                let micros = array.as_primitive::<TimestampMicrosecondType>();
                let millis: TimestampMillisecondArray =
                    micros.unary(|value| value.div_euclid(1000));
                Arc::new(millis.with_timezone_opt(zone.clone()))
            }
            (Date32, _, Int64) => cast(&cast(array, &Int32)?, to_type)?,
            _ => cast(array, to_type)?,
        };
        if converted.data_type() == to_type {
            return Ok(converted);
        }
        cast(&converted, to_type)
    }

    fn fields(
        &self,
        array: &StructArray,
        from: &Fields,
        to: &Fields,
        matching: Matching,
    ) -> Result<StructArray> {
        let found = matching.find(from, to)?;
        let columns = found.iter().zip(to).map(|(found, to)| match found {
            Some(index) => self.convert(array.column(*index), &from[*index], to),
            None => Ok(new_null_array(to.data_type(), array.len())),
        });
        let columns = columns.collect::<Result<Vec<_>>>()?;
        let nulls = array.nulls().cloned();
        let length = array.len();
        Ok(StructArray::try_new_with_length(
            to.clone(),
            columns,
            nulls,
            length,
        )?)
    }

    /// The values of a union of several types: a number of the larger type, or a struct with a
    /// field for each type.
    fn union(&self, union: &UnionArray, to: &Field) -> Result<ArrayRef> {
        let DataType::Union(members, _) = union.data_type() else {
            return exec_err!("not a union");
        };
        let members = members
            .iter()
            .filter(|(_, member)| member.data_type() != &DataType::Null);
        let members = members.map(|(id, _)| id).collect::<Vec<_>>();
        let length = union.len();
        // The values of a member, and NULL in the rows of others.
        let values = |id: i8| {
            let rows = (0..length).map(|row| {
                let own = union.type_id(row) == id;
                own.then(|| u32::try_from(union.value_offset(row)).ok())
                    .flatten()
            });
            take(union.child(id), &UInt32Array::from_iter(rows), None)
        };
        match (members.as_slice(), to.data_type()) {
            ([], to) => Ok(new_null_array(to, length)),
            ([id], _) => self.convert(&values(*id)?, to, to),
            (members, DataType::Struct(fields)) if members.len() == fields.len() => {
                let columns = members.iter().zip(fields);
                let columns = columns.map(|(id, field)| self.convert(&values(*id)?, field, field));
                let columns = columns.collect::<Result<Vec<_>>>()?;
                let set = (0..length).map(|row| members.contains(&union.type_id(row)));
                let nulls = Some(set.collect());
                Ok(Arc::new(StructArray::try_new(
                    fields.clone(),
                    columns,
                    nulls,
                )?))
            }
            (members, to) => {
                let members = members.iter().map(|id| Ok((*id, cast(&values(*id)?, to)?)));
                let members = members.collect::<Result<Vec<_>>>()?;
                let arrays = members.iter().map(|(_, array)| array.as_ref());
                let rows = (0..length).map(|row| {
                    let id = union.type_id(row);
                    let member = members.iter().position(|(member, _)| *member == id);
                    // Any of them is NULL in the row of a NULL.
                    (member.unwrap_or_default(), row)
                });
                Ok(interleave(
                    &arrays.collect::<Vec<_>>(),
                    &rows.collect::<Vec<_>>(),
                )?)
            }
        }
    }
}

fn cast(array: &ArrayRef, to: &DataType) -> Result<ArrayRef> {
    let options = CastOptions {
        safe: false,
        ..Default::default()
    };
    Ok(cast_with_options(array, to, &options)?)
}

/// Texts as the symbols of an enum, whose schema gives these in JSON.
fn enumerated(array: &ArrayRef, symbols: &str) -> Result<ArrayRef> {
    let symbols = serde_json::from_str::<Vec<String>>(symbols)
        .map_err(|error| exec_datafusion_err!("malformed Avro enum: {error}"))?;
    let texts = cast(array, &DataType::Utf8)?;
    let keys = texts.as_string::<i32>().iter().map(|text| {
        let Some(text) = text else {
            return Ok(None);
        };
        match symbols.iter().position(|symbol| symbol == text) {
            Some(index) => Ok(i32::try_from(index).ok()),
            None => exec_err!("`{text}` is not one of the symbols of an Avro enum: {symbols:?}"),
        }
    });
    let keys = keys.collect::<Result<Int32Array>>()?;
    let symbols = StringArray::from_iter_values(&symbols);
    Ok(Arc::new(DictionaryArray::try_new(keys, Arc::new(symbols))?))
}
