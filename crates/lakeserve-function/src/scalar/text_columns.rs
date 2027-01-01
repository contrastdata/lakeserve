//! Columns that a reader of a text format appends to, value by value. Rows arrive in one pass, and
//! some turn out to be malformed halfway, so a column can drop the values after a row.

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, ArrowPrimitiveType, BinaryArray, BooleanArray, BooleanBufferBuilder,
    Int64Array, ListArray, MapArray, PrimitiveArray, RecordBatch, RecordBatchOptions, StringArray,
    StructArray, new_empty_array,
};
use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
use datafusion::arrow::datatypes::{
    DataType, Date32Type, Decimal128Type, Field, FieldRef, Fields, Float32Type, Float64Type,
    Int8Type, Int16Type, Int32Type, Int64Type, IntervalUnit, SchemaRef, TimeUnit,
    TimestampMicrosecondType,
};
use datafusion_common::cast::as_struct_array;
use datafusion_common::{Result, ScalarValue, exec_err};
use lakeserve_common_datafusion::variant::is_variant_storage_field;

use crate::scalar::datetime::spark_interval::string_to_calendar_interval;
use crate::scalar::spark_string_to_interval::IntervalFormat;
use crate::scalar::spark_temporal_cast::from_counts;
use crate::scalar::variant::json_writer::VariantWriter;

/// The values of a column of a primitive type.
pub(crate) struct Primitive<T: ArrowPrimitiveType> {
    values: Vec<T::Native>,
    valid: BooleanBufferBuilder,
    data_type: DataType,
}

impl<T: ArrowPrimitiveType> Primitive<T> {
    fn new(data_type: &DataType, capacity: usize) -> Self {
        Self {
            values: Vec::with_capacity(capacity),
            valid: BooleanBufferBuilder::new(capacity),
            data_type: data_type.clone(),
        }
    }

    /// Appends a value, and returns whether there is one.
    #[inline]
    pub(crate) fn push(&mut self, value: Option<T::Native>) -> bool {
        if let Some(value) = value {
            self.values.push(value);
            self.valid.append(true);
        }
        value.is_some()
    }

    fn finish(mut self) -> ArrayRef {
        let nulls = nulls(&mut self.valid);
        Arc::new(PrimitiveArray::<T>::new(self.values.into(), nulls).with_data_type(self.data_type))
    }
}

fn nulls(valid: &mut BooleanBufferBuilder) -> Option<NullBuffer> {
    Some(NullBuffer::new(valid.finish())).filter(|nulls| nulls.null_count() > 0)
}

/// The values of a column of strings or bytes.
pub(crate) struct Bytes {
    pub(crate) data: Vec<u8>,
    offsets: Vec<i32>,
    valid: BooleanBufferBuilder,
}

impl Bytes {
    fn new(capacity: usize) -> Self {
        Self {
            data: vec![],
            offsets: offsets(capacity),
            valid: BooleanBufferBuilder::new(capacity),
        }
    }

    /// Ends a value whose bytes are in `data`. `finish` checks that the offsets fit.
    pub(crate) fn end(&mut self, valid: bool) {
        self.offsets.push(self.data.len() as i32);
        self.valid.append(valid);
    }

    pub(crate) fn value(&self, row: usize) -> &[u8] {
        &self.data[self.offsets[row] as usize..self.offsets[row + 1] as usize]
    }

    pub(crate) fn truncate(&mut self, len: usize) {
        self.data.truncate(self.offsets[len] as usize);
        self.offsets.truncate(len + 1);
        self.valid.truncate(len);
    }
}

fn offsets(capacity: usize) -> Vec<i32> {
    let mut offsets = Vec::with_capacity(capacity + 1);
    offsets.push(0);
    offsets
}

/// The offsets of a list or string column, whose last value ends at `end`.
fn finish_offsets(offsets: Vec<i32>, end: usize) -> Result<OffsetBuffer<i32>> {
    if i32::try_from(end).is_err() {
        return exec_err!("a column read from text has more than 2 GiB of values in one batch");
    }
    Ok(OffsetBuffer::new(ScalarBuffer::from(offsets)))
}

pub(crate) struct Struct {
    pub(crate) fields: Fields,
    pub(crate) columns: Vec<Column>,
    pub(crate) valid: BooleanBufferBuilder,
    /// The fields by name, when there are too many of them to compare each.
    by_name: Option<HashMap<String, usize>>,
    /// The field that takes the text of a malformed row.
    pub(crate) corrupt: Option<usize>,
}

impl Struct {
    /// The field of a key. Most rows have the fields in the same order, so `next` is tried first.
    #[inline]
    pub(crate) fn find(&self, key: &str, next: usize) -> Option<usize> {
        if self
            .fields
            .get(next)
            .is_some_and(|field| field.name() == key)
        {
            return Some(next);
        }
        match &self.by_name {
            Some(by_name) => by_name.get(key).copied(),
            None => self.fields.iter().position(|field| field.name() == key),
        }
    }

    /// Appends a struct of NULLs, or a NULL.
    pub(crate) fn append(&mut self, valid: bool) {
        for column in &mut self.columns {
            column.append_null();
        }
        self.valid.append(valid);
    }

    /// Drops the rows after the first `len`, and any part of the row after them.
    pub(crate) fn truncate(&mut self, len: usize) {
        for column in &mut self.columns {
            column.truncate(len);
        }
        self.valid.truncate(len);
    }

    /// Names the field that takes the text of a malformed row, if there is one.
    pub(crate) fn set_corrupt_record(&mut self, name: &str) -> Result<()> {
        self.corrupt = self.fields.iter().position(|field| field.name() == name);
        match self.corrupt.map(|field| self.fields[field].data_type()) {
            None | Some(DataType::Utf8) => Ok(()),
            Some(other) => exec_err!(
                "[INVALID_CORRUPT_RECORD_TYPE] The column `{name}` for corrupt records must have the nullable STRING type, but got {other}"
            ),
        }
    }

    pub(crate) fn write_corrupt_record(&mut self, row: usize, text: &str) {
        if let Some(corrupt) = self.corrupt
            && let Column::String(texts) = &mut self.columns[corrupt]
        {
            texts.truncate(row);
            texts.data.extend_from_slice(text.as_bytes());
            texts.end(true);
        }
    }
}

pub(crate) enum Column {
    Boolean(BooleanBufferBuilder, BooleanBufferBuilder),
    Int8(Primitive<Int8Type>),
    Int16(Primitive<Int16Type>),
    Int32(Primitive<Int32Type>),
    Int64(Primitive<Int64Type>),
    Float32(Primitive<Float32Type>),
    Float64(Primitive<Float64Type>),
    Decimal(Primitive<Decimal128Type>, u8, i8),
    Date(Primitive<Date32Type>),
    Timestamp(Primitive<TimestampMicrosecondType>),
    TimestampNtz(Primitive<TimestampMicrosecondType>),
    String(Bytes),
    Binary(Bytes),
    List {
        field: FieldRef,
        values: Box<Column>,
        offsets: Vec<i32>,
        valid: BooleanBufferBuilder,
    },
    Map {
        field: FieldRef,
        sorted: bool,
        keys: Bytes,
        values: Box<Column>,
        offsets: Vec<i32>,
        valid: BooleanBufferBuilder,
    },
    Struct(Struct),
    /// The months or microseconds of intervals.
    Interval(IntervalFormat, Vec<Option<i64>>, DataType),
    /// Variants, and the fields of their type.
    Variant(Box<VariantWriter>, Fields),
    /// A type without a parser of its own.
    Other(DataType, Vec<ScalarValue>),
}

/// Calls a method of the values, or evaluates to `$other` for the columns that are not primitive.
macro_rules! primitive {
    ($column:expr, $values:ident => $primitive:expr, $($other:tt)+) => {
        match $column {
            Column::Int8($values) => $primitive,
            Column::Int16($values) => $primitive,
            Column::Int32($values) => $primitive,
            Column::Int64($values) => $primitive,
            Column::Float32($values) => $primitive,
            Column::Float64($values) => $primitive,
            Column::Decimal($values, ..) => $primitive,
            Column::Date($values) => $primitive,
            Column::Timestamp($values) | Column::TimestampNtz($values) => $primitive,
            $($other)+
        }
    };
}

impl Column {
    pub(crate) fn try_new(data_type: &DataType, capacity: usize) -> Result<Self> {
        Self::of_field(&Field::new("", data_type.clone(), true), capacity)
    }

    /// A column for the values of a field, whose metadata says more about some types.
    fn of_field(field: &Field, capacity: usize) -> Result<Self> {
        let data_type = field.data_type();
        Ok(match data_type {
            DataType::Boolean => Self::Boolean(
                BooleanBufferBuilder::new(capacity),
                BooleanBufferBuilder::new(capacity),
            ),
            DataType::Int8 => Self::Int8(Primitive::new(data_type, capacity)),
            DataType::Int16 => Self::Int16(Primitive::new(data_type, capacity)),
            DataType::Int32 => Self::Int32(Primitive::new(data_type, capacity)),
            DataType::Int64 => Self::Int64(Primitive::new(data_type, capacity)),
            DataType::Float32 => Self::Float32(Primitive::new(data_type, capacity)),
            DataType::Float64 => Self::Float64(Primitive::new(data_type, capacity)),
            DataType::Decimal128(precision, scale) => {
                Self::Decimal(Primitive::new(data_type, capacity), *precision, *scale)
            }
            DataType::Date32 => Self::Date(Primitive::new(data_type, capacity)),
            DataType::Timestamp(TimeUnit::Microsecond, Some(_)) => {
                Self::Timestamp(Primitive::new(data_type, capacity))
            }
            DataType::Timestamp(TimeUnit::Microsecond, None) => {
                Self::TimestampNtz(Primitive::new(data_type, capacity))
            }
            DataType::Utf8 => Self::String(Bytes::new(capacity)),
            DataType::Binary => Self::Binary(Bytes::new(capacity)),
            DataType::List(field) => Self::List {
                field: Arc::clone(field),
                values: Box::new(Self::of_field(field, capacity)?),
                offsets: offsets(capacity),
                valid: BooleanBufferBuilder::new(capacity),
            },
            DataType::Map(field, sorted) => {
                let (key, value) = match field.data_type() {
                    DataType::Struct(fields) if fields.len() == 2 => (&fields[0], &fields[1]),
                    other => return exec_err!("the entries of a map are a struct, not {other}"),
                };
                if key.data_type() != &DataType::Utf8 {
                    return exec_err!(
                        "only maps whose keys are STRING can be read, not {}",
                        key.data_type()
                    );
                }
                Self::Map {
                    field: Arc::clone(field),
                    sorted: *sorted,
                    keys: Bytes::new(capacity),
                    values: Box::new(Self::of_field(value, capacity)?),
                    offsets: offsets(capacity),
                    valid: BooleanBufferBuilder::new(capacity),
                }
            }
            DataType::Duration(TimeUnit::Microsecond)
            | DataType::Interval(IntervalUnit::YearMonth) => {
                let format = IntervalFormat::try_new(field)?;
                Self::Interval(format, Vec::with_capacity(capacity), data_type.clone())
            }
            DataType::Struct(fields) if is_variant_storage_field(field) => {
                Self::Variant(Box::default(), fields.clone())
            }
            DataType::Struct(fields) => Self::Struct(Struct {
                fields: fields.clone(),
                columns: fields
                    .iter()
                    .map(|field| Self::of_field(field, capacity))
                    .collect::<Result<_>>()?,
                valid: BooleanBufferBuilder::new(capacity),
                by_name: (fields.len() > 16).then(|| {
                    let names = fields.iter().map(|field| field.name().clone());
                    names.zip(0..).collect()
                }),
                corrupt: None,
            }),
            other => Self::Other(other.clone(), Vec::with_capacity(capacity)),
        })
    }

    pub(crate) fn len(&self) -> usize {
        primitive!(self, column => column.values.len(),
            Self::Boolean(_, valid) | Self::List { valid, .. } | Self::Map { valid, .. } => valid.len(),
            Self::String(bytes) | Self::Binary(bytes) => bytes.valid.len(),
            Self::Struct(column) => column.valid.len(),
            Self::Interval(_, values, _) => values.len(),
            Self::Variant(variants, _) => variants.len(),
            Self::Other(_, values) => values.len(),
        )
    }

    pub(crate) fn append_null(&mut self) {
        primitive!(self, column => {
                column.values.push(Default::default());
                column.valid.append(false);
            },
            Self::Boolean(values, valid) => {
                values.append(false);
                valid.append(false);
            }
            Self::String(bytes) | Self::Binary(bytes) => bytes.end(false),
            Self::List { values, offsets, valid, .. } | Self::Map { values, offsets, valid, .. } => {
                offsets.push(values.len() as i32);
                valid.append(false);
            }
            Self::Struct(column) => column.append(false),
            Self::Interval(_, values, _) => values.push(None),
            Self::Variant(variants, _) => variants.append_null(),
            Self::Other(_, values) => values.push(ScalarValue::Null),
        )
    }

    /// Drops the values after the first `len`, and any part of the value after them.
    pub(crate) fn truncate(&mut self, len: usize) {
        primitive!(self, column => {
                column.values.truncate(len);
                column.valid.truncate(len);
            },
            Self::Boolean(values, valid) => {
                values.truncate(len);
                valid.truncate(len);
            }
            Self::String(bytes) | Self::Binary(bytes) => bytes.truncate(len),
            Self::List { values, offsets, valid, .. } => {
                values.truncate(offsets[len] as usize);
                offsets.truncate(len + 1);
                valid.truncate(len);
            }
            Self::Map { keys, values, offsets, valid, .. } => {
                keys.truncate(offsets[len] as usize);
                values.truncate(offsets[len] as usize);
                offsets.truncate(len + 1);
                valid.truncate(len);
            }
            Self::Struct(column) => column.truncate(len),
            Self::Interval(_, values, _) => values.truncate(len),
            Self::Variant(variants, _) => variants.truncate(len),
            Self::Other(_, values) => values.truncate(len),
        )
    }

    pub(crate) fn finish(self) -> Result<ArrayRef> {
        Ok(primitive!(self, column => column.finish(),
            Self::Boolean(mut values, mut valid) => {
                Arc::new(BooleanArray::new(values.finish(), nulls(&mut valid)))
            }
            Self::String(bytes) => Arc::new(strings(bytes)?),
            Self::Binary(mut bytes) => {
                let offsets = finish_offsets(bytes.offsets, bytes.data.len())?;
                let nulls = nulls(&mut bytes.valid);
                Arc::new(BinaryArray::try_new(offsets, bytes.data.into(), nulls)?)
            }
            Self::List { field, values, offsets, mut valid } => {
                let offsets = finish_offsets(offsets, values.len())?;
                let values = values.finish()?;
                Arc::new(ListArray::try_new(field, offsets, values, nulls(&mut valid))?)
            }
            Self::Map { field, sorted, keys, values, offsets, mut valid } => {
                let DataType::Struct(fields) = field.data_type() else {
                    return exec_err!("the entries of a map are a struct");
                };
                let offsets = finish_offsets(offsets, values.len())?;
                let columns: Vec<ArrayRef> = vec![Arc::new(strings(keys)?), values.finish()?];
                let entries = StructArray::try_new(fields.clone(), columns, None)?;
                let nulls = nulls(&mut valid);
                Arc::new(MapArray::try_new(field, offsets, entries, nulls, sorted)?)
            }
            Self::Struct(mut column) => {
                let len = column.valid.len();
                let nulls = nulls(&mut column.valid);
                let columns = column.columns.into_iter().map(Self::finish).collect::<Result<_>>()?;
                Arc::new(StructArray::try_new_with_length(column.fields, columns, nulls, len)?)
            }
            Self::Interval(_, values, data_type) => {
                from_counts(Int64Array::from(values), &data_type)?
            }
            Self::Variant(variants, fields) => {
                // Each part of a variant is found by its name.
                let (names, parts, nulls) = variants.finish()?.into_parts();
                let columns = fields.iter().map(|field| match names.find(field.name()) {
                    Some((part, _)) => Ok(Arc::clone(&parts[part])),
                    None => exec_err!("a variant has no `{}`", field.name()),
                });
                let columns = columns.collect::<Result<_>>()?;
                Arc::new(StructArray::try_new(fields, columns, nulls)?)
            }
            Self::Other(data_type, values) => {
                let null = ScalarValue::try_new_null(&data_type)?;
                let values = values.into_iter().map(|value| match value {
                    ScalarValue::Null => null.clone(),
                    value => value,
                });
                match values.len() {
                    0 => new_empty_array(&data_type),
                    _ => ScalarValue::iter_to_array(values)?,
                }
            }
        ))
    }
}

fn strings(mut bytes: Bytes) -> Result<StringArray> {
    let offsets = finish_offsets(bytes.offsets, bytes.data.len())?;
    let nulls = nulls(&mut bytes.valid);
    Ok(StringArray::try_new(offsets, bytes.data.into(), nulls)?)
}

/// The rows of a file, whose columns are the fields of a struct.
pub(crate) fn rows_to_batch(rows: &ArrayRef, schema: &SchemaRef) -> Result<RecordBatch> {
    let rows = as_struct_array(rows)?;
    let options = RecordBatchOptions::new().with_row_count(Some(rows.len()));
    let (schema, columns) = (Arc::clone(schema), rows.columns().to_vec());
    Ok(RecordBatch::try_new_with_options(
        schema, columns, &options,
    )?)
}

impl Column {
    /// Appends a value whose text is the same in all formats, and returns whether there is one.
    /// Each format reads the other types in its own way.
    pub(crate) fn push_plain(&mut self, text: &str) -> bool {
        match self {
            Self::Interval(format, values, _) => {
                let count = format.parse(text).ok();
                values.extend(count.map(Some));
                count.is_some()
            }
            Self::Other(data_type, values) => {
                let value = match data_type {
                    DataType::Interval(IntervalUnit::MonthDayNano) => {
                        let interval = string_to_calendar_interval(text).ok();
                        interval.map(|interval| ScalarValue::IntervalMonthDayNano(Some(interval)))
                    }
                    _ if data_type.is_nested() => None,
                    _ => ScalarValue::try_from_string(text.to_string(), data_type).ok(),
                };
                let any = value.is_some();
                values.extend(value);
                any
            }
            _ => false,
        }
    }
}
