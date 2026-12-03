//! The values of a column as Iceberg's statistics files take them: each value's single-value
//! binary serialization (`Conversions.toByteBuffer`), 4 little-endian bytes for an int or date, 8
//! for a long, time or timestamp, the IEEE 754 bits of a float or double, the UTF-8 bytes of a
//! string, the minimal two's complement big-endian bytes of a decimal's unscaled value, and the
//! bytes themselves of binary, fixed and UUID values.

use arrow::array::{Array, ArrayRef, AsArray};
use arrow::datatypes::{
    DataType, Date32Type, Decimal128Type, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type,
    Int64Type, Time64MicrosecondType, TimeUnit, TimestampMicrosecondType, TimestampNanosecondType,
};
use datafusion_common::{Result, exec_err};

/// Whether values of `data_type` have a single-value serialization.
pub(super) fn supported(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Null
            | DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Float32
            | DataType::Float64
            | DataType::Date32
            | DataType::Time64(TimeUnit::Microsecond)
            | DataType::Timestamp(TimeUnit::Microsecond | TimeUnit::Nanosecond, _)
            | DataType::Decimal128(_, _)
            | DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
            | DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView
            | DataType::FixedSizeBinary(_)
    )
}

/// Calls `visit` with the serialization of each non-null value of `values`, written to `scratch`
/// where it is not the value's own bytes.
pub(super) fn for_each_single_value(
    values: &ArrayRef,
    scratch: &mut Vec<u8>,
    mut visit: impl FnMut(&[u8]),
) -> Result<()> {
    for_each_single_value_or_null(values, scratch, |value| {
        if let Some(value) = value {
            visit(value)
        }
    })
}

/// Calls `visit` with the serialization of each value of `values`, in order, and with `None` for
/// each null.
pub(super) fn for_each_single_value_or_null(
    values: &ArrayRef,
    scratch: &mut Vec<u8>,
    mut visit: impl FnMut(Option<&[u8]>),
) -> Result<()> {
    macro_rules! fixed {
        ($type:ty, $to:expr) => {
            for value in values.as_primitive::<$type>().iter() {
                match value {
                    Some(value) => visit(Some(&$to(value))),
                    None => visit(None),
                }
            }
        };
    }
    macro_rules! variable {
        ($array:expr) => {
            for value in $array.iter() {
                visit(value.map(|value| value.as_ref()));
            }
        };
    }
    match values.data_type() {
        DataType::Null => {
            for _ in 0..values.len() {
                visit(None);
            }
        }
        DataType::Boolean => {
            for value in values.as_boolean().iter() {
                match value {
                    Some(value) => visit(Some(&[u8::from(value)])),
                    None => visit(None),
                }
            }
        }
        DataType::Int8 => fixed!(Int8Type, |v: i8| i32::from(v).to_le_bytes()),
        DataType::Int16 => fixed!(Int16Type, |v: i16| i32::from(v).to_le_bytes()),
        DataType::Int32 => fixed!(Int32Type, |v: i32| v.to_le_bytes()),
        DataType::Int64 => fixed!(Int64Type, |v: i64| v.to_le_bytes()),
        DataType::Float32 => fixed!(Float32Type, |v: f32| v.to_le_bytes()),
        DataType::Float64 => fixed!(Float64Type, |v: f64| v.to_le_bytes()),
        DataType::Date32 => fixed!(Date32Type, |v: i32| v.to_le_bytes()),
        DataType::Time64(TimeUnit::Microsecond) => {
            fixed!(Time64MicrosecondType, |v: i64| v.to_le_bytes())
        }
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            fixed!(TimestampMicrosecondType, |v: i64| v.to_le_bytes())
        }
        DataType::Timestamp(TimeUnit::Nanosecond, _) => {
            fixed!(TimestampNanosecondType, |v: i64| v.to_le_bytes())
        }
        DataType::Decimal128(_, _) => {
            for value in values.as_primitive::<Decimal128Type>().iter() {
                match value {
                    Some(value) => {
                        unscaled_bytes(value, scratch);
                        visit(Some(scratch));
                    }
                    None => visit(None),
                }
            }
        }
        DataType::Utf8 => variable!(values.as_string::<i32>()),
        DataType::LargeUtf8 => variable!(values.as_string::<i64>()),
        DataType::Utf8View => variable!(values.as_string_view()),
        DataType::Binary => variable!(values.as_binary::<i32>()),
        DataType::LargeBinary => variable!(values.as_binary::<i64>()),
        DataType::BinaryView => variable!(values.as_binary_view()),
        DataType::FixedSizeBinary(_) => variable!(values.as_fixed_size_binary()),
        data_type => return exec_err!("unsupported input type {data_type}"),
    }
    Ok(())
}

/// The unscaled value of a decimal as Java's `BigInteger.toByteArray` gives it: the fewest
/// big-endian two's complement bytes that hold it with its sign.
fn unscaled_bytes(value: i128, out: &mut Vec<u8>) {
    out.clear();
    let bytes = value.to_be_bytes();
    let sign = if value < 0 { 0xff } else { 0x00 };
    let mut start = 0;
    // A leading byte is redundant if it only repeats the sign the next byte's top bit carries.
    while start < bytes.len() - 1
        && bytes[start] == sign
        && (bytes[start + 1] & 0x80) == (sign & 0x80)
    {
        start += 1;
    }
    out.extend_from_slice(&bytes[start..]);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decimals_hash_their_minimal_big_endian_bytes() {
        let mut out = vec![];
        for (value, expected) in [
            (0_i128, vec![0x00]),
            (1, vec![0x01]),
            (127, vec![0x7f]),
            (128, vec![0x00, 0x80]),
            (255, vec![0x00, 0xff]),
            (256, vec![0x01, 0x00]),
            (-1, vec![0xff]),
            (-128, vec![0x80]),
            (-129, vec![0xff, 0x7f]),
            (12_345, vec![0x30, 0x39]),
        ] {
            unscaled_bytes(value, &mut out);
            assert_eq!(out, expected, "{value}");
        }
    }
}
