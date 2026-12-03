//! Spark's `lpad` and `rpad` of a BINARY, as `ByteArray.lpad` and `ByteArray.rpad` pad bytes.
//! <https://github.com/apache/spark/blob/v4.1.0/common/unsafe/src/main/java/org/apache/spark/unsafe/types/ByteArray.java#L131>

use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, BinaryBuilder};
use datafusion::arrow::datatypes::{DataType, Int32Type};
use datafusion_common::{Result, exec_err};
use datafusion_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility};

use crate::error::{invalid_arg_count_exec_err, unsupported_data_types_exec_err};

/// `lpad(bytes, length, pad)` or `rpad(bytes, length, pad)` of a BINARY: `bytes` cut or padded
/// with repeats of `pad` to `length` bytes, on the left or the right.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkBinaryPad {
    signature: Signature,
    left: bool,
}

impl SparkBinaryPad {
    pub fn left() -> Self {
        Self::new(true)
    }

    pub fn right() -> Self {
        Self::new(false)
    }

    fn new(left: bool) -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
            left,
        }
    }
}

impl ScalarUDFImpl for SparkBinaryPad {
    fn name(&self) -> &str {
        if self.left {
            "spark_binary_lpad"
        } else {
            "spark_binary_rpad"
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Binary)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let rows = args.number_rows;
        let arrays = args
            .args
            .iter()
            .map(|arg| arg.to_array(rows))
            .collect::<Result<Vec<ArrayRef>>>()?;
        let [bytes, length, pad] = arrays.as_slice() else {
            return Err(invalid_arg_count_exec_err(
                self.name(),
                (3, 3),
                arrays.len(),
            ));
        };
        let (bytes, length, pad) = (
            bytes.as_binary::<i32>(),
            length.as_primitive::<Int32Type>(),
            pad.as_binary::<i32>(),
        );
        let mut builder = BinaryBuilder::with_capacity(rows, 0);
        for row in 0..rows {
            if bytes.is_null(row) || length.is_null(row) || pad.is_null(row) {
                builder.append_null();
                continue;
            }
            let length = usize::try_from(length.value(row)).unwrap_or(0);
            builder.append_value(padded(bytes.value(row), length, pad.value(row), self.left));
        }
        Ok(ColumnarValue::Array(Arc::new(builder.finish())))
    }

    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        let [bytes, length, pad] = types else {
            return Err(invalid_arg_count_exec_err(self.name(), (3, 3), types.len()));
        };
        let binary = |t: &DataType| {
            matches!(
                t,
                DataType::Binary | DataType::LargeBinary | DataType::BinaryView | DataType::Null
            )
        };
        if !binary(bytes) || !binary(pad) {
            return Err(unsupported_data_types_exec_err(
                self.name(),
                "BINARY, INT, BINARY",
                types,
            ));
        }
        if !length.is_integer() && *length != DataType::Null {
            return exec_err!("{}: the length is an integer, not {length}", self.name());
        }
        Ok(vec![DataType::Binary, DataType::Int32, DataType::Binary])
    }
}

/// The first `length` bytes of `bytes`, after (left) or before (right) as many bytes of repeated
/// `pad` as make up `length`; with an empty `pad`, `bytes` cut to `length`.
fn padded(bytes: &[u8], length: usize, pad: &[u8], left: bool) -> Vec<u8> {
    let kept = &bytes[..bytes.len().min(length)];
    if pad.is_empty() {
        return kept.to_vec();
    }
    let padding = pad.iter().copied().cycle().take(length - kept.len());
    if left {
        padding.chain(kept.iter().copied()).collect()
    } else {
        kept.iter().copied().chain(padding).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pads_as_spark_does() {
        let bytes = [0xaa, 0xbb];
        for (length, pad, left, expected) in [
            (5, &[0x00][..], true, &[0x00, 0x00, 0x00, 0xaa, 0xbb][..]),
            (5, &[0x11, 0x22], true, &[0x11, 0x22, 0x11, 0xaa, 0xbb]),
            (5, &[0x11, 0x22], false, &[0xaa, 0xbb, 0x11, 0x22, 0x11]),
            (1, &[0x11], true, &[0xaa]),
            (1, &[0x11], false, &[0xaa]),
            (0, &[0x11], true, &[]),
            (5, &[], true, &[0xaa, 0xbb]),
        ] {
            assert_eq!(
                padded(&bytes, length, pad, left),
                expected,
                "{length} {pad:?} {left}"
            );
        }
    }
}
