//! Record batches on a mesh stream, one message per batch: a small header and an Arrow IPC stream
//! of the batch with its integer columns narrowed. A column of keys, dates or decimals is sent as
//! offsets from the batch's least value in the narrowest unsigned type that holds the batch's
//! range, and widened back by the reader. The buffers may also be compressed.

use std::sync::Arc;

use bytes::{Buf, BufMut, Bytes};
use datafusion::arrow::array::{
    Array, ArrayRef, ArrowPrimitiveType, AsArray, GenericByteViewArray, PrimitiveArray,
    RecordBatch, RecordBatchOptions, UInt8Array, UInt16Array, UInt32Array,
};
use datafusion::arrow::buffer::{Buffer, ScalarBuffer};
use datafusion::arrow::compute::{max, min};
use datafusion::arrow::datatypes::{
    ByteViewType, DataType, Date32Type, Date64Type, Decimal128Type, Field, Int32Type, Int64Type,
    Schema, SchemaRef, TimeUnit, TimestampMicrosecondType, TimestampMillisecondType,
    TimestampNanosecondType, TimestampSecondType, UInt8Type, UInt16Type, UInt32Type,
};
use datafusion::arrow::ipc::CompressionType;
use datafusion::arrow::ipc::reader::StreamDecoder;
use datafusion::arrow::ipc::writer::{IpcWriteOptions, StreamEncoder, StreamWriter};
use datafusion::common::{Result, internal_datafusion_err, internal_err};
use lakeserve_mesh::MeshCompression;

/// The IPC codec that compresses the buffers of batches sent on mesh streams.
fn ipc_codec(compression: MeshCompression) -> Option<CompressionType> {
    match compression {
        MeshCompression::None => None,
        MeshCompression::Lz4 => Some(CompressionType::LZ4_FRAME),
        MeshCompression::Zstd => Some(CompressionType::ZSTD),
    }
}

/// Encodes the messages of a stream of batches.
#[derive(Debug, Clone)]
pub(crate) struct BatchEncoder {
    options: IpcWriteOptions,
}

impl BatchEncoder {
    pub(crate) fn new(compression: MeshCompression) -> Self {
        #[expect(
            clippy::expect_used,
            reason = "the default metadata version supports compression"
        )]
        let options = IpcWriteOptions::default()
            .try_with_compression(ipc_codec(compression))
            .expect("IPC metadata V5 supports compression");
        Self { options }
    }

    /// The message for one batch: the base of each narrowed column, then the batch as narrowed.
    pub(crate) fn encode(&self, batch: &RecordBatch) -> Result<Bytes> {
        let (header, narrowed) = Self::prepare(batch)?;
        let Some(narrowed) = narrowed else {
            return Ok(header.into());
        };
        let mut writer =
            StreamWriter::try_new_with_options(header, &narrowed.schema(), self.options.clone())?;
        writer.write(&narrowed)?;
        Ok(Bytes::from(std::mem::take(writer.get_mut())))
    }

    /// Preserve the same IPC message as encode, sharing the large value
    /// buffers with the caller while batching metadata and short buffers.
    pub(crate) fn encode_parts(&self, batch: &RecordBatch) -> Result<Vec<Bytes>> {
        const MIN_BUFFER: usize = 16 << 10;
        let (mut header, narrowed) = Self::prepare(batch)?;
        let Some(narrowed) = narrowed else {
            return Ok(vec![header.into()]);
        };
        let mut encoder =
            StreamEncoder::try_new_with_options(&narrowed.schema(), self.options.clone())?;
        let buffers = encoder.encode(&narrowed)?;
        let mut parts = Vec::new();
        for buffer in buffers {
            if buffer.len() < MIN_BUFFER {
                header.extend_from_slice(&buffer);
            } else {
                if !header.is_empty() {
                    parts.push(Bytes::from(std::mem::take(&mut header)));
                }
                parts.push(Bytes::from(buffer));
            }
        }
        if !header.is_empty() {
            parts.push(Bytes::from(header));
        }
        Ok(parts)
    }

    fn prepare(batch: &RecordBatch) -> Result<(Vec<u8>, Option<RecordBatch>)> {
        let compacted = compact_views(batch)?;
        let batch = compacted.as_ref().unwrap_or(batch);
        let mut header = Vec::with_capacity(2 + 17 * batch.num_columns());
        header.put_u16_le(batch.num_columns() as u16);
        // A batch without columns, as `COUNT(*)` reads, is only its row count, which an IPC
        // stream of no buffers does not carry.
        if batch.num_columns() == 0 {
            header.put_u64_le(batch.num_rows() as u64);
            return Ok((header, None));
        }
        let mut fields = Vec::with_capacity(batch.num_columns());
        let mut columns = Vec::with_capacity(batch.num_columns());
        for (field, column) in batch.schema().fields().iter().zip(batch.columns()) {
            match narrow(column) {
                Some((narrowed, base)) => {
                    header.put_u8(1);
                    header.put_i128_le(base);
                    fields.push(Field::new(
                        field.name(),
                        narrowed.data_type().clone(),
                        field.is_nullable(),
                    ));
                    columns.push(narrowed);
                }
                None => {
                    header.put_u8(0);
                    fields.push(field.as_ref().clone());
                    columns.push(Arc::clone(column));
                }
            }
        }
        let narrowed = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)?;
        Ok((header, Some(narrowed)))
    }
}

/// Values that are sent as offsets from a base.
trait Offset: ArrowPrimitiveType {
    fn wide(value: Self::Native) -> i128;
    fn from_wide(value: i128) -> Self::Native;
}

macro_rules! offset {
    ($($type:ty => $native:ty),*) => {
        $(impl Offset for $type {
            fn wide(value: $native) -> i128 {
                value.into()
            }
            fn from_wide(value: i128) -> $native {
                value as $native
            }
        })*
    };
}

offset!(
    Int32Type => i32,
    Int64Type => i64,
    Date32Type => i32,
    Date64Type => i64,
    TimestampSecondType => i64,
    TimestampMillisecondType => i64,
    TimestampMicrosecondType => i64,
    TimestampNanosecondType => i64,
    Decimal128Type => i128
);

/// `column` as offsets from its least value, in the narrowest unsigned type that holds its range,
/// and that value; `None` if no type narrower than its own does.
fn narrow(column: &ArrayRef) -> Option<(ArrayRef, i128)> {
    match column.data_type() {
        DataType::Int32 => narrow_values::<Int32Type>(column),
        DataType::Int64 => narrow_values::<Int64Type>(column),
        DataType::Date32 => narrow_values::<Date32Type>(column),
        DataType::Date64 => narrow_values::<Date64Type>(column),
        DataType::Timestamp(TimeUnit::Second, _) => narrow_values::<TimestampSecondType>(column),
        DataType::Timestamp(TimeUnit::Millisecond, _) => {
            narrow_values::<TimestampMillisecondType>(column)
        }
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            narrow_values::<TimestampMicrosecondType>(column)
        }
        DataType::Timestamp(TimeUnit::Nanosecond, _) => {
            narrow_values::<TimestampNanosecondType>(column)
        }
        DataType::Decimal128(..) => narrow_values::<Decimal128Type>(column),
        _ => None,
    }
}

fn narrow_values<T: Offset>(column: &ArrayRef) -> Option<(ArrayRef, i128)> {
    let array = column.as_primitive::<T>();
    let (base, top) = (T::wide(min(array)?), T::wide(max(array)?));
    let range = top.checked_sub(base)?;
    let width = size_of::<T::Native>();
    let nulls = array.nulls().cloned();
    // Null slots hold any value: their offsets wrap, and are never read.
    let offsets = array
        .values()
        .iter()
        .map(|&value| T::wide(value).wrapping_sub(base) as u64);
    let narrowed: ArrayRef = if range <= i128::from(u8::MAX) && width > 1 {
        Arc::new(UInt8Array::new(offsets.map(|o| o as u8).collect(), nulls))
    } else if range <= i128::from(u16::MAX) && width > 2 {
        Arc::new(UInt16Array::new(offsets.map(|o| o as u16).collect(), nulls))
    } else if range <= i128::from(u32::MAX) && width > 4 {
        Arc::new(UInt32Array::new(offsets.map(|o| o as u32).collect(), nulls))
    } else {
        return None;
    };
    Some((narrowed, base))
}

/// `narrowed` widened back to `data_type`, from offsets over `base`.
fn widen(narrowed: &ArrayRef, base: i128, data_type: &DataType) -> Result<ArrayRef> {
    match data_type {
        DataType::Int32 => widen_values::<Int32Type>(narrowed, base, data_type),
        DataType::Int64 => widen_values::<Int64Type>(narrowed, base, data_type),
        DataType::Date32 => widen_values::<Date32Type>(narrowed, base, data_type),
        DataType::Date64 => widen_values::<Date64Type>(narrowed, base, data_type),
        DataType::Timestamp(TimeUnit::Second, _) => {
            widen_values::<TimestampSecondType>(narrowed, base, data_type)
        }
        DataType::Timestamp(TimeUnit::Millisecond, _) => {
            widen_values::<TimestampMillisecondType>(narrowed, base, data_type)
        }
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            widen_values::<TimestampMicrosecondType>(narrowed, base, data_type)
        }
        DataType::Timestamp(TimeUnit::Nanosecond, _) => {
            widen_values::<TimestampNanosecondType>(narrowed, base, data_type)
        }
        DataType::Decimal128(..) => widen_values::<Decimal128Type>(narrowed, base, data_type),
        other => internal_err!("a mesh message narrowed a column of type {other}"),
    }
}

fn widen_values<T: Offset>(
    narrowed: &ArrayRef,
    base: i128,
    data_type: &DataType,
) -> Result<ArrayRef> {
    fn values<N: ArrowPrimitiveType, T: Offset>(
        narrowed: &ArrayRef,
        base: i128,
    ) -> ScalarBuffer<T::Native>
    where
        N::Native: Into<u64>,
    {
        narrowed
            .as_primitive::<N>()
            .values()
            .iter()
            .map(|&offset| T::from_wide(base.wrapping_add(i128::from(offset.into()))))
            .collect()
    }
    let values = match narrowed.data_type() {
        DataType::UInt8 => values::<UInt8Type, T>(narrowed, base),
        DataType::UInt16 => values::<UInt16Type, T>(narrowed, base),
        DataType::UInt32 => values::<UInt32Type, T>(narrowed, base),
        other => return internal_err!("a mesh message narrowed a column to {other}"),
    };
    Ok(Arc::new(
        PrimitiveArray::<T>::new(values, narrowed.nulls().cloned())
            .with_data_type(data_type.clone()),
    ))
}

/// `batch` with its mostly unused view buffers compacted, if it has any. Filters and takes keep the
/// whole data buffers of their source, and Arrow IPC writes those buffers whole.
fn compact_views(batch: &RecordBatch) -> Result<Option<RecordBatch>> {
    fn wasteful<T: ByteViewType + ?Sized>(array: &GenericByteViewArray<T>) -> bool {
        let buffers: usize = array.data_buffers().iter().map(|b| b.len()).sum();
        // The low 32 bits of a view are the value's length; values over 12 bytes are out of line.
        let used: usize = array
            .views()
            .iter()
            .map(|&view| view as u32 as usize)
            .filter(|&length| length > 12)
            .sum();
        buffers > 2 * used + 4096
    }
    let mut columns: Option<Vec<ArrayRef>> = None;
    for (index, column) in batch.columns().iter().enumerate() {
        let compacted: ArrayRef = match column.data_type() {
            DataType::Utf8View if wasteful(column.as_string_view()) => {
                Arc::new(column.as_string_view().gc())
            }
            DataType::BinaryView if wasteful(column.as_binary_view()) => {
                Arc::new(column.as_binary_view().gc())
            }
            _ => continue,
        };
        columns.get_or_insert_with(|| batch.columns().to_vec())[index] = compacted;
    }
    match columns {
        Some(columns) => Ok(Some(RecordBatch::try_new(batch.schema(), columns)?)),
        None => Ok(None),
    }
}

/// Decodes the messages of a stream of batches of `schema`.
pub(crate) struct BatchDecoder {
    schema: SchemaRef,
}

impl BatchDecoder {
    pub(crate) fn new(schema: SchemaRef) -> Self {
        Self { schema }
    }

    /// Decodes one message into its batch.
    pub(crate) fn decode(&self, mut message: Bytes) -> Result<RecordBatch> {
        let truncated = || internal_datafusion_err!("a mesh message is truncated");
        if message.remaining() < 2 {
            return Err(truncated());
        }
        let count = message.get_u16_le() as usize;
        if count == 0 {
            if message.remaining() < 8 || !self.schema.fields().is_empty() {
                return internal_err!("a mesh message carried no columns for a stream of some");
            }
            let rows = usize::try_from(message.get_u64_le())
                .map_err(|_| internal_datafusion_err!("a mesh message carried too many rows"))?;
            return Ok(RecordBatch::try_new_with_options(
                Arc::clone(&self.schema),
                vec![],
                &RecordBatchOptions::new().with_row_count(Some(rows)),
            )?);
        }
        let mut bases = Vec::with_capacity(count);
        for _ in 0..count {
            if !message.has_remaining() {
                return Err(truncated());
            }
            bases.push(match message.get_u8() {
                0 => None,
                _ if message.remaining() < 16 => return Err(truncated()),
                _ => Some(message.get_i128_le()),
            });
        }
        let mut buffer = Buffer::from_slice_ref(message.as_ref());
        let mut decoder = StreamDecoder::new();
        let mut batch = None;
        while !buffer.is_empty() {
            if let Some(decoded) = decoder.decode(&mut buffer)?
                && batch.replace(decoded).is_some()
            {
                return internal_err!("a mesh message carried more than one batch");
            }
        }
        let Some(batch) = batch else {
            return internal_err!("a mesh message carried no batch");
        };
        if batch.num_columns() != count || count != self.schema.fields().len() {
            return internal_err!(
                "a mesh message carried {} columns for a stream of {}",
                batch.num_columns(),
                self.schema.fields().len()
            );
        }
        let columns = batch
            .columns()
            .iter()
            .zip(&bases)
            .zip(self.schema.fields())
            .map(|((column, base), field)| match base {
                Some(base) => widen(column, *base, field.data_type()),
                None => Ok(Arc::clone(column)),
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(RecordBatch::try_new(Arc::clone(&self.schema), columns)?)
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{
        BooleanArray, Date32Array, Decimal128Array, DictionaryArray, Int32Array, Int64Array,
        StringArray, StringViewArray, TimestampMicrosecondArray,
    };
    use datafusion::arrow::compute::filter;
    use datafusion::arrow::datatypes::{DataType, Field, Int32Type, Schema};

    use super::*;

    #[test]
    fn views_left_over_from_a_filter_are_compacted() {
        let long: Vec<String> = (0..1000)
            .map(|i| format!("a value long enough to be out of line {i}"))
            .collect();
        let all = StringViewArray::from_iter_values(long.iter());
        let keep = BooleanArray::from_iter((0..1000).map(|i| Some(i == 7)));
        let one = filter(&all, &keep).unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new(
            "s",
            DataType::Utf8View,
            false,
        )]));
        let batch = RecordBatch::try_new(schema.clone(), vec![one]).unwrap();
        let encoder = BatchEncoder::new(MeshCompression::None);
        let message = encoder.encode(&batch).unwrap();
        assert!(
            message.len() < 2000,
            "{} bytes for one value",
            message.len()
        );
        assert_eq!(
            BatchDecoder::new(Arc::clone(&schema))
                .decode(message)
                .unwrap(),
            batch
        );
    }

    #[test]
    fn batches_without_columns_keep_their_rows() {
        let schema = Arc::new(Schema::empty());
        let batch = RecordBatch::try_new_with_options(
            Arc::clone(&schema),
            vec![],
            &RecordBatchOptions::new().with_row_count(Some(820)),
        )
        .unwrap();
        for compression in [MeshCompression::None, MeshCompression::Lz4] {
            let message = BatchEncoder::new(compression).encode(&batch).unwrap();
            let decoded = BatchDecoder::new(Arc::clone(&schema))
                .decode(message)
                .unwrap();
            assert_eq!(decoded.num_rows(), 820);
        }
    }

    #[test]
    fn repetitive_batches_are_compressed() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from(vec![7i64; 100_000]))],
        )
        .unwrap();
        let encoder = BatchEncoder::new(MeshCompression::Lz4);
        let message = encoder.encode(&batch).unwrap();
        assert!(
            message.len() < 100_000,
            "{} bytes for 800 KB of values",
            message.len()
        );
        assert_eq!(
            BatchDecoder::new(Arc::clone(&schema))
                .decode(message)
                .unwrap(),
            batch
        );
    }

    #[test]
    fn integer_columns_are_sent_narrow_and_read_wide() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("key", DataType::Int64, true),
            Field::new("quantity", DataType::Decimal128(15, 2), false),
            Field::new("day", DataType::Date32, false),
            Field::new(
                "at",
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                false,
            ),
            Field::new("wide", DataType::Int64, false),
            Field::new("small", DataType::Int32, false),
        ]));
        let rows = 10_000;
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter((0..rows).map(|i| {
                    (i % 7 != 0).then_some(4_000_000_000 + i64::from(i) * 37)
                }))),
                Arc::new(
                    Decimal128Array::from_iter_values(
                        (0..rows).map(|i| 100 + i128::from(i % 5000)),
                    )
                    .with_precision_and_scale(15, 2)
                    .unwrap(),
                ),
                Arc::new(Date32Array::from_iter_values(
                    (0..rows).map(|i| 9000 + i % 2500),
                )),
                Arc::new(
                    TimestampMicrosecondArray::from_iter_values(
                        (0..rows).map(|i| 1_700_000_000_000_000 + i64::from(i)),
                    )
                    .with_timezone("UTC"),
                ),
                Arc::new(Int64Array::from_iter_values(
                    (0..rows).map(|i| if i % 2 == 0 { i64::MIN } else { i64::MAX }),
                )),
                Arc::new(Int32Array::from_iter_values(
                    (0..rows).map(|i| -3 + i % 200),
                )),
            ],
        )
        .unwrap();
        let encoder = BatchEncoder::new(MeshCompression::None);
        let message = encoder.encode(&batch).unwrap();
        // 8 + 16 + 4 + 8 + 8 + 4 = 48 bytes a row wide; 4 + 2 + 2 + 2 + 8 + 1 = 19 narrowed.
        assert!(
            message.len() < rows as usize * 21,
            "{} bytes",
            message.len()
        );
        assert_eq!(BatchDecoder::new(schema).decode(message).unwrap(), batch);
    }

    #[test]
    fn segmented_write_preserves_ipc_and_shares_large_values() {
        let names = StringArray::from_iter_values((0..3000).map(|i| format!("long value {i}")));
        let batch = RecordBatch::try_from_iter([
            (
                "id",
                Arc::new(Int64Array::from_iter_values(0..3000)) as ArrayRef,
            ),
            ("name", Arc::new(names.clone()) as ArrayRef),
        ])
        .unwrap();
        for compression in [
            MeshCompression::None,
            MeshCompression::Lz4,
            MeshCompression::Zstd,
        ] {
            let encoder = BatchEncoder::new(compression);
            let parts = encoder.encode_parts(&batch).unwrap();
            if matches!(compression, MeshCompression::None) {
                assert!(
                    parts
                        .iter()
                        .any(|b| b.as_ptr() == names.value_data().as_ptr())
                );
            }
            let message = Bytes::from(parts.concat());
            assert_eq!(message, encoder.encode(&batch).unwrap());
            assert_eq!(
                BatchDecoder::new(batch.schema()).decode(message).unwrap(),
                batch
            );
        }
    }

    #[test]
    fn batches_round_trip_one_message_each() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
            Field::new(
                "tag",
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
                true,
            ),
        ]));
        let batch = |ids: Vec<i64>, tags: Vec<&str>| {
            RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int64Array::from(ids.clone())),
                    Arc::new(StringArray::from_iter(
                        ids.iter().map(|i| Some(format!("n{i}"))),
                    )),
                    Arc::new(tags.into_iter().collect::<DictionaryArray<Int32Type>>()),
                ],
            )
            .unwrap()
        };
        let batches = [
            batch(vec![1, 2, 3], vec!["a", "b", "a"]),
            batch(vec![4], vec!["c"]),
        ];
        let encoder = BatchEncoder::new(MeshCompression::None);
        let decoder = BatchDecoder::new(Arc::clone(&schema));
        for expected in batches {
            let message = encoder.encode(&expected).unwrap();
            assert_eq!(encoder.encode_parts(&expected).unwrap().concat(), message);
            assert_eq!(decoder.decode(message).unwrap(), expected);
        }
    }
}
