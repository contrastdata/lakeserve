use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, ArrowPrimitiveType, Int32Array, OffsetSizeTrait, PrimitiveArray,
};
use datafusion::arrow::datatypes::{DataType, Int32Type, Int64Type};
use datafusion_common::cast::{as_generic_string_array, as_int32_array, as_string_view_array};
use datafusion_common::types::{NativeType, logical_int32, logical_string};
use datafusion_common::utils::datafusion_strsim;
use datafusion_common::{Result, ScalarValue, exec_err};
use datafusion_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility};
use datafusion_expr_common::signature::{Coercion, TypeSignature, TypeSignatureClass};
use lakeserve_common_datafusion::type_coercion::binary_type_coercion::{
    binary_to_string_coercion, string_coercion,
};

use crate::functions_utils::make_scalar_function;

/// Spark-compatible `levenshtein` function.
///
/// Differs from DataFusion core's `levenshtein` in that it supports an optional
/// third argument `threshold`. When the computed Levenshtein distance exceeds
/// the threshold, the function returns -1 instead of the actual distance.
///
/// ```text
/// levenshtein('kitten', 'sitting')     -- returns 3
/// levenshtein('kitten', 'sitting', 2)  -- returns -1 (distance 3 > threshold 2)
/// levenshtein('kitten', 'sitting', 4)  -- returns 3  (distance 3 <= threshold 4)
/// ```
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct Levenshtein {
    signature: Signature,
}

impl Default for Levenshtein {
    fn default() -> Self {
        Self::new()
    }
}

impl Levenshtein {
    pub fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![
                    TypeSignature::Coercible(vec![
                        Coercion::new_exact(TypeSignatureClass::Native(logical_string())),
                        Coercion::new_exact(TypeSignatureClass::Native(logical_string())),
                    ]),
                    TypeSignature::Coercible(vec![
                        Coercion::new_exact(TypeSignatureClass::Native(logical_string())),
                        Coercion::new_exact(TypeSignatureClass::Native(logical_string())),
                        Coercion::new_implicit(
                            TypeSignatureClass::Native(logical_int32()),
                            vec![TypeSignatureClass::Integer],
                            NativeType::Int32,
                        ),
                    ]),
                ],
                Volatility::Immutable,
            ),
        }
    }
}

impl ScalarUDFImpl for Levenshtein {
    fn name(&self) -> &str {
        "levenshtein"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        if let Some(coercion_data_type) = string_coercion(&arg_types[0], &arg_types[1])
            .or_else(|| binary_to_string_coercion(&arg_types[0], &arg_types[1]))
        {
            match coercion_data_type {
                DataType::LargeUtf8 => Ok(DataType::Int64),
                DataType::Utf8 | DataType::Utf8View => Ok(DataType::Int32),
                other => exec_err!("levenshtein requires Utf8, LargeUtf8 or Utf8View, got {other}"),
            }
        } else {
            exec_err!(
                "Unsupported data types for levenshtein. Expected Utf8, LargeUtf8 or Utf8View"
            )
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs { args, .. } = args;

        // Determine the coerced string type (handles mixed Utf8 + LargeUtf8)
        let coerced_type = string_coercion(&args[0].data_type(), &args[1].data_type())
            .or_else(|| binary_to_string_coercion(&args[0].data_type(), &args[1].data_type()))
            .unwrap_or(DataType::Utf8);

        // Spark returns NULL when any scalar argument is NULL.
        let null_int = |dt: &DataType| match dt {
            DataType::LargeUtf8 => ColumnarValue::Scalar(ScalarValue::Int64(None)),
            _ => ColumnarValue::Scalar(ScalarValue::Int32(None)),
        };
        for arg in &args {
            if matches!(arg, ColumnarValue::Scalar(s) if s.is_null()) {
                return Ok(null_int(&coerced_type));
            }
        }

        match coerced_type {
            DataType::Utf8View | DataType::Utf8 => {
                make_scalar_function(spark_levenshtein::<i32>, vec![])(&args)
            }
            DataType::LargeUtf8 => make_scalar_function(spark_levenshtein::<i64>, vec![])(&args),
            other => {
                exec_err!("Unsupported data type {other:?} for function levenshtein")
            }
        }
    }
}

/// The distances of pairs of strings, or -1 for those above the threshold of their row.
fn distances<'a, T: ArrowPrimitiveType<Native: From<i32>>>(
    left: impl Iterator<Item = Option<&'a str>>,
    right: impl Iterator<Item = Option<&'a str>>,
    threshold: Option<&Int32Array>,
) -> PrimitiveArray<T> {
    let mut cache = vec![];
    let mut positions = [0; 128];
    left.zip(right)
        .enumerate()
        .map(|(row, (left, right))| {
            let distance = distance(left?, right?, &mut positions, &mut cache) as i32;
            let above = threshold.is_some_and(|threshold| {
                distance
                    > if threshold.is_null(row) {
                        0
                    } else {
                        threshold.value(row)
                    }
            });
            Some(T::Native::from(if above { -1 } else { distance }))
        })
        .collect()
}

/// The Levenshtein distance of two strings. `positions` is all zero before and after.
fn distance(left: &str, right: &str, positions: &mut [u64; 128], cache: &mut Vec<usize>) -> usize {
    if !left.is_ascii() || !right.is_ascii() {
        return datafusion_strsim::levenshtein_with_buffer(left, right, cache);
    }
    // What the strings start and end with in common does not count.
    let (left, right) = (left.as_bytes(), right.as_bytes());
    let common = left.iter().zip(right).take_while(|(l, r)| l == r).count();
    let (left, right) = (&left[common..], &right[common..]);
    let ends = left.iter().rev().zip(right.iter().rev());
    let common = ends.take_while(|(l, r)| l == r).count();
    let left = &left[..left.len() - common];
    let right = &right[..right.len() - common];
    let (short, long) = match left.len() <= right.len() {
        true => (left, right),
        false => (right, left),
    };
    match short.len() {
        0 => long.len(),
        1..=64 => bit_parallel_distance(short, long, positions),
        _ => match (std::str::from_utf8(short), std::str::from_utf8(long)) {
            (Ok(short), Ok(long)) => datafusion_strsim::levenshtein_with_buffer(short, long, cache),
            _ => 0,
        },
    }
}

/// The algorithm of Myers in the form of Hyyrö, which computes a column of the table of distances
/// with a few operations on words whose bits are the rows, at most 64.
/// <https://doi.org/10.1145/316542.316550>
fn bit_parallel_distance(short: &[u8], long: &[u8], positions: &mut [u64; 128]) -> usize {
    for (row, byte) in short.iter().enumerate() {
        positions[usize::from(*byte)] |= 1 << row;
    }
    let last = 1_u64 << (short.len() - 1);
    // The rows whose distance is one more, or one less, than that of the row above.
    let (mut more, mut less) = (u64::MAX, 0_u64);
    let mut distance = short.len();
    for byte in long {
        let equal = positions[usize::from(*byte)];
        let vertical = equal | less;
        let horizontal = ((equal & more).wrapping_add(more) ^ more) | equal;
        let right_more = less | !(horizontal | more);
        let right_less = more & horizontal;
        distance += usize::from(right_more & last != 0);
        distance -= usize::from(right_less & last != 0);
        let right_more = (right_more << 1) | 1;
        more = (right_less << 1) | !(vertical | right_more);
        less = right_more & vertical;
    }
    for byte in short {
        positions[usize::from(*byte)] = 0;
    }
    distance
}

/// Spark-compatible Levenshtein distance with optional threshold.
fn spark_levenshtein<T: OffsetSizeTrait>(args: &[ArrayRef]) -> Result<ArrayRef> {
    if args.len() < 2 || args.len() > 3 {
        return exec_err!("levenshtein expects 2 or 3 arguments, got {}", args.len());
    }

    let str1 = &args[0];
    let str2 = &args[1];
    let threshold = if args.len() == 3 {
        Some(as_int32_array(&args[2])?)
    } else {
        None
    };

    if let Some(coercion_data_type) = string_coercion(str1.data_type(), str2.data_type())
        .or_else(|| binary_to_string_coercion(str1.data_type(), str2.data_type()))
    {
        let str1 = if str1.data_type() == &coercion_data_type {
            Arc::clone(str1)
        } else {
            datafusion::arrow::compute::kernels::cast::cast(str1, &coercion_data_type)?
        };
        let str2 = if str2.data_type() == &coercion_data_type {
            Arc::clone(str2)
        } else {
            datafusion::arrow::compute::kernels::cast::cast(str2, &coercion_data_type)?
        };

        match coercion_data_type {
            DataType::Utf8View => Ok(Arc::new(distances::<Int32Type>(
                as_string_view_array(&str1)?.iter(),
                as_string_view_array(&str2)?.iter(),
                threshold,
            ))),
            DataType::Utf8 => Ok(Arc::new(distances::<Int32Type>(
                as_generic_string_array::<T>(&str1)?.iter(),
                as_generic_string_array::<T>(&str2)?.iter(),
                threshold,
            ))),
            DataType::LargeUtf8 => Ok(Arc::new(distances::<Int64Type>(
                as_generic_string_array::<T>(&str1)?.iter(),
                as_generic_string_array::<T>(&str2)?.iter(),
                threshold,
            ))),
            other => {
                exec_err!(
                    "levenshtein was called with {other} datatype arguments. It requires Utf8View, Utf8 or LargeUtf8."
                )
            }
        }
    } else {
        exec_err!("Unsupported data types for levenshtein. Expected Utf8, LargeUtf8 or Utf8View")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The quick way agrees with the table of distances for strings of every kind of length.
    #[test]
    fn bit_parallel_distances_are_those_of_the_table() {
        let mut state = 7_u64;
        let mut random = |below: u64| {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1);
            (state >> 33) % below
        };
        let (mut positions, mut cache) = ([0; 128], vec![]);
        for _ in 0..20_000 {
            let mut text = |longest| {
                let len = random(longest);
                let letters = 1 + random(4);
                (0..len)
                    .map(|_| char::from(b'a' + random(letters) as u8))
                    .collect::<String>()
            };
            let (left, right) = (text(70), text(90));
            assert_eq!(
                distance(&left, &right, &mut positions, &mut cache),
                datafusion_strsim::levenshtein_with_buffer(&left, &right, &mut vec![]),
                "{left} {right}"
            );
            assert_eq!(positions, [0; 128]);
        }
        assert_eq!(distance("é", "e", &mut positions, &mut cache), 1);
    }
}
