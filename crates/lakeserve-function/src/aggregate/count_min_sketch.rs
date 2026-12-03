use std::fmt::Debug;

use arrow::array::{Array, ArrayRef, AsArray, BinaryArray};
use arrow::datatypes::{DataType, Field, FieldRef, Int8Type, Int16Type, Int32Type, Int64Type};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::utils::{AggregateOrderSensitivity, format_state_name};
use datafusion::logical_expr::{
    Accumulator, AggregateUDFImpl, Signature, TypeSignature, Volatility,
};
use datafusion_common::{DataFusionError, Result, ScalarValue, exec_err};
use datafusion_spark::function::hash::murmur3::spark_compatible_murmur3_hash;

use super::utils::get_scalar_value;
use crate::error::{invalid_arg_count_exec_err, unsupported_data_type_exec_err};
use crate::scalar::math::java_random::JavaRandom;

const PRIME_MODULUS: i64 = (1i64 << 31) - 1;
const COUNT_MIN_SKETCH_VERSION: i32 = 1;
/// The largest serialized sketch, 2^31 - 1 bytes: the sketch is one BINARY value, which Arrow's
/// 32-bit offsets and Spark's `toByteArray` (a Java array) both limit to that size.
const MAX_SERIALIZED_BYTES: usize = i32::MAX as usize;
/// The bytes of the header: version, total count, depth and width.
const HEADER_BYTES: usize = 20;

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct CountMinSketchFunction {
    signature: Signature,
}

impl Default for CountMinSketchFunction {
    fn default() -> Self {
        Self::new()
    }
}

impl CountMinSketchFunction {
    pub fn new() -> Self {
        Self {
            signature: Signature::one_of(vec![TypeSignature::Any(4)], Volatility::Immutable),
        }
    }
}

impl AggregateUDFImpl for CountMinSketchFunction {
    fn name(&self) -> &str {
        "count_min_sketch"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn order_sensitivity(&self) -> AggregateOrderSensitivity {
        AggregateOrderSensitivity::Insensitive
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        validate_count_min_sketch_types(arg_types)?;
        Ok(DataType::Binary)
    }

    fn accumulator(&self, acc_args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let eps = resolve_float64_literal(&acc_args, 1, "eps")?;
        let confidence = resolve_float64_literal(&acc_args, 2, "confidence")?;
        let seed = resolve_seed_literal(&acc_args, 3)?;
        Ok(Box::new(CountMinSketchAccumulator::new(
            eps, confidence, seed,
        )?))
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        Ok(vec![
            Field::new(
                format_state_name(args.name, "count_min_sketch"),
                DataType::Binary,
                true,
            )
            .into(),
        ])
    }
}

#[derive(Debug)]
struct CountMinSketchAccumulator {
    sketch: SparkCountMinSketch,
}

impl CountMinSketchAccumulator {
    fn new(eps: f64, confidence: f64, seed: i32) -> Result<Self> {
        Ok(Self {
            sketch: SparkCountMinSketch::new(eps, confidence, seed)?,
        })
    }
}

impl Accumulator for CountMinSketchAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        self.sketch.update_from_array(&values[0])
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        Ok(ScalarValue::Binary(Some(self.sketch.serialize())))
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self) + self.sketch.size()
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![ScalarValue::Binary(Some(self.sketch.serialize()))])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let Some(states) = as_binary_array(&states[0], "count_min_sketch state")? else {
            return Ok(());
        };
        for row in 0..states.len() {
            if !states.is_null(row) {
                let other = SparkCountMinSketch::deserialize(states.value(row))?;
                self.sketch.merge(&other)?;
            }
        }
        Ok(())
    }
}

#[derive(Debug)]
struct SparkCountMinSketch {
    depth: usize,
    width: usize,
    total_count: i64,
    hash_a: Vec<i64>,
    table: Vec<i64>,
}

impl SparkCountMinSketch {
    fn new(eps: f64, confidence: f64, seed: i32) -> Result<Self> {
        validate_parameters(eps, confidence)?;
        let width = (2.0 / eps).ceil();
        let depth = (-(-confidence).ln_1p() / 2.0_f64.ln()).ceil();
        if !depth.is_finite() || depth <= 0.0 || depth > i32::MAX as f64 {
            return exec_err!("count_min_sketch computed invalid depth {depth}");
        }
        // A width too large for a `usize` saturates, and fails the size check.
        let width = width as usize;
        let depth = depth as usize;
        if !matches!(serialized_size(depth, width), Some(size) if size <= MAX_SERIALIZED_BYTES) {
            return exec_err!(
                "count_min_sketch: eps {eps} and confidence {confidence} need a table of {depth} rows of {width} counts, more than the {MAX_SERIALIZED_BYTES} bytes a sketch can take; use a larger eps or a smaller confidence"
            );
        }
        let entries = depth * width;
        let mut rng = JavaRandom::new(seed as i64 as u64);
        let hash_a = (0..depth)
            .map(|_| {
                rng.next_i32_bound(i32::MAX)
                    .map(|value| value as i64)
                    .ok_or_else(|| {
                        DataFusionError::Internal(
                            "count_min_sketch random hash bound must be positive".to_string(),
                        )
                    })
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Self {
            depth,
            width,
            total_count: 0,
            hash_a,
            table: vec![0; entries],
        })
    }

    fn size(&self) -> usize {
        self.hash_a.capacity() * std::mem::size_of::<i64>()
            + self.table.capacity() * std::mem::size_of::<i64>()
    }

    fn update_from_array(&mut self, values: &ArrayRef) -> Result<()> {
        // Downcast once outside the row loop: the data type and the concrete array
        // are loop-invariant, so dispatching per row would re-pay the match + downcast
        // on every element of the batch. `iter().flatten()` skips nulls without a
        // per-row branch.
        match values.data_type() {
            DataType::Int8 => {
                for v in values.as_primitive::<Int8Type>().iter().flatten() {
                    self.add_long(v as i64);
                }
            }
            DataType::Int16 => {
                for v in values.as_primitive::<Int16Type>().iter().flatten() {
                    self.add_long(v as i64);
                }
            }
            DataType::Int32 => {
                for v in values.as_primitive::<Int32Type>().iter().flatten() {
                    self.add_long(v as i64);
                }
            }
            DataType::Int64 => {
                for v in values.as_primitive::<Int64Type>().iter().flatten() {
                    self.add_long(v);
                }
            }
            DataType::Binary => {
                for v in values.as_binary::<i32>().iter().flatten() {
                    self.add_binary(v);
                }
            }
            DataType::Utf8 => {
                for v in values.as_string::<i32>().iter().flatten() {
                    self.add_binary(v.as_bytes());
                }
            }
            DataType::LargeUtf8 => {
                for v in values.as_string::<i64>().iter().flatten() {
                    self.add_binary(v.as_bytes());
                }
            }
            DataType::Utf8View => {
                for v in values.as_string_view().iter().flatten() {
                    self.add_binary(v.as_bytes());
                }
            }
            DataType::Null => {}
            data_type => {
                return Err(unsupported_data_type_exec_err(
                    "count_min_sketch",
                    "TINYINT, SMALLINT, INT, BIGINT, STRING or BINARY",
                    data_type,
                ));
            }
        }
        Ok(())
    }

    fn add_long(&mut self, item: i64) {
        for row in 0..self.depth {
            let bucket = self.hash_long(item, row);
            self.table[row * self.width + bucket] += 1;
        }
        self.total_count += 1;
    }

    fn add_binary(&mut self, item: &[u8]) {
        // Compute the two base hashes once, then derive each row's bucket inline
        // (mirrors `add_long`) so a per-element bucket Vec is never allocated.
        let hash1 = spark_compatible_murmur3_hash(item, 0) as i32;
        let hash2 = spark_compatible_murmur3_hash(item, hash1 as u32) as i32;
        for row in 0..self.depth {
            let hash = hash1.wrapping_add((row as i32).wrapping_mul(hash2));
            let bucket = (hash % self.width as i32).wrapping_abs() as usize;
            self.table[row * self.width + bucket] += 1;
        }
        self.total_count += 1;
    }

    fn merge(&mut self, other: &Self) -> Result<()> {
        if self.depth != other.depth {
            return exec_err!("Cannot merge count_min_sketch values of different depth");
        }
        if self.width != other.width {
            return exec_err!("Cannot merge count_min_sketch values of different width");
        }
        if self.hash_a != other.hash_a {
            return exec_err!("Cannot merge count_min_sketch values of different seed");
        }
        // Counts add as Spark's longs do, wrapping on overflow.
        for (left, right) in self.table.iter_mut().zip(other.table.iter()) {
            *left = left.wrapping_add(*right);
        }
        self.total_count = self.total_count.wrapping_add(other.total_count);
        Ok(())
    }

    fn serialize(&self) -> Vec<u8> {
        let mut bytes =
            Vec::with_capacity(serialized_size(self.depth, self.width).unwrap_or(HEADER_BYTES));
        bytes.extend_from_slice(&COUNT_MIN_SKETCH_VERSION.to_be_bytes());
        bytes.extend_from_slice(&self.total_count.to_be_bytes());
        bytes.extend_from_slice(&(self.depth as i32).to_be_bytes());
        bytes.extend_from_slice(&(self.width as i32).to_be_bytes());
        for value in &self.hash_a {
            bytes.extend_from_slice(&value.to_be_bytes());
        }
        for value in &self.table {
            bytes.extend_from_slice(&value.to_be_bytes());
        }
        bytes
    }

    fn deserialize(bytes: &[u8]) -> Result<Self> {
        let mut offset = 0;
        let version = read_i32_be(bytes, &mut offset, "version")?;
        if version != COUNT_MIN_SKETCH_VERSION {
            return exec_err!("Unexpected Count-Min Sketch version number ({version})");
        }
        let total_count = read_i64_be(bytes, &mut offset, "total_count")?;
        let depth = read_i32_be(bytes, &mut offset, "depth")?;
        let width = read_i32_be(bytes, &mut offset, "width")?;
        if depth <= 0 || width <= 0 {
            return exec_err!("Invalid Count-Min Sketch dimensions: depth={depth}, width={width}");
        }
        let depth = depth as usize;
        let width = width as usize;
        // The header's sizes must account for the bytes exactly before anything is allocated.
        if serialized_size(depth, width) != Some(bytes.len()) {
            return exec_err!(
                "a Count-Min Sketch of depth {depth} and width {width} cannot be {} bytes",
                bytes.len()
            );
        }
        let entries = depth * width;
        let mut hash_a = Vec::with_capacity(depth);
        for _ in 0..depth {
            hash_a.push(read_i64_be(bytes, &mut offset, "hash_a")?);
        }
        let mut table = Vec::with_capacity(entries);
        for _ in 0..entries {
            table.push(read_i64_be(bytes, &mut offset, "table")?);
        }
        Ok(Self {
            depth,
            width,
            total_count,
            hash_a,
            table,
        })
    }

    fn hash_long(&self, item: i64, row: usize) -> usize {
        let mut hash = self.hash_a[row].wrapping_mul(item);
        hash = hash.wrapping_add(hash >> 32);
        hash &= PRIME_MODULUS;
        (hash as i32 % self.width as i32) as usize
    }
}

/// The serialized size of a sketch of `depth` rows of `width` counts: the header, a hash seed per
/// row and the table, in longs.
fn serialized_size(depth: usize, width: usize) -> Option<usize> {
    depth
        .checked_mul(width)?
        .checked_add(depth)?
        .checked_mul(8)?
        .checked_add(HEADER_BYTES)
}

fn validate_parameters(eps: f64, confidence: f64) -> Result<()> {
    if !eps.is_finite() || eps <= 0.0 {
        return exec_err!("count_min_sketch requires eps to be positive, got {eps}");
    }
    if !confidence.is_finite() || confidence <= 0.0 || confidence >= 1.0 {
        return exec_err!(
            "count_min_sketch requires confidence to be in the range (0.0, 1.0), got {confidence}"
        );
    }
    Ok(())
}

fn validate_count_min_sketch_types(arg_types: &[DataType]) -> Result<()> {
    if arg_types.len() != 4 {
        return Err(invalid_arg_count_exec_err(
            "count_min_sketch",
            (4, 4),
            arg_types.len(),
        ));
    }
    match &arg_types[0] {
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::Binary
        | DataType::Utf8
        | DataType::LargeUtf8
        | DataType::Utf8View
        | DataType::Null => {}
        data_type => {
            return Err(unsupported_data_type_exec_err(
                "count_min_sketch",
                "TINYINT, SMALLINT, INT, BIGINT, STRING or BINARY",
                data_type,
            ));
        }
    }
    if !matches!(arg_types[1], DataType::Float64) {
        return exec_err!(
            "count_min_sketch requires a double eps argument, got {}",
            arg_types[1]
        );
    }
    if !matches!(arg_types[2], DataType::Float64) {
        return exec_err!(
            "count_min_sketch requires a double confidence argument, got {}",
            arg_types[2]
        );
    }
    if !matches!(arg_types[3], DataType::Int32 | DataType::Int64) {
        return exec_err!(
            "count_min_sketch requires an integer seed argument, got {}",
            arg_types[3]
        );
    }
    Ok(())
}

fn resolve_float64_literal(args: &AccumulatorArgs, index: usize, name: &str) -> Result<f64> {
    let value = args.exprs.get(index).ok_or_else(|| {
        DataFusionError::Plan(format!("count_min_sketch requires a {name} argument"))
    })?;
    let value = get_scalar_value(value).map_err(|_| {
        DataFusionError::Plan(format!(
            "count_min_sketch requires {name} to be a constant double value"
        ))
    })?;
    // `validate_count_min_sketch_types` already rejects anything but Float64 for
    // eps/confidence, so only the Float64 literal can reach here.
    match value {
        ScalarValue::Float64(Some(value)) => Ok(value),
        value => Err(DataFusionError::Plan(format!(
            "count_min_sketch requires {name} to be a non-null double literal, got {}",
            value.data_type()
        ))),
    }
}

fn resolve_seed_literal(args: &AccumulatorArgs, index: usize) -> Result<i32> {
    let value = args.exprs.get(index).ok_or_else(|| {
        DataFusionError::Plan("count_min_sketch requires a seed argument".to_string())
    })?;
    let value = get_scalar_value(value).map_err(|_| {
        DataFusionError::Plan("count_min_sketch requires seed to be a constant integer".to_string())
    })?;
    match value {
        ScalarValue::Int32(Some(value)) => Ok(value),
        ScalarValue::Int64(Some(value)) => Ok(value as i32),
        value => Err(DataFusionError::Plan(format!(
            "count_min_sketch requires seed to be a non-null integer literal, got {}",
            value.data_type()
        ))),
    }
}

fn read_i32_be(bytes: &[u8], offset: &mut usize, name: &'static str) -> Result<i32> {
    Ok(i32::from_be_bytes(read_array(bytes, offset, name)?))
}

fn read_i64_be(bytes: &[u8], offset: &mut usize, name: &'static str) -> Result<i64> {
    Ok(i64::from_be_bytes(read_array(bytes, offset, name)?))
}

fn read_array<const N: usize>(
    bytes: &[u8],
    offset: &mut usize,
    name: &'static str,
) -> Result<[u8; N]> {
    let end = offset.checked_add(N).ok_or_else(|| {
        DataFusionError::Execution(format!("Count-Min Sketch offset overflow reading {name}"))
    })?;
    let slice = bytes.get(*offset..end).ok_or_else(|| {
        DataFusionError::Execution(format!("Count-Min Sketch is truncated reading {name}"))
    })?;
    let mut out = [0; N];
    out.copy_from_slice(slice);
    *offset = end;
    Ok(out)
}

fn as_binary_array<'a>(array: &'a ArrayRef, context: &str) -> Result<Option<&'a BinaryArray>> {
    if matches!(array.data_type(), DataType::Null) {
        return Ok(None);
    }
    array
        .as_any()
        .downcast_ref::<BinaryArray>()
        .map(Some)
        .ok_or_else(|| {
            DataFusionError::Internal(format!(
                "{context} expected BinaryArray, got {}",
                array.data_type()
            ))
        })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::Int64Array;

    use super::*;

    #[test]
    fn sizes_from_the_arguments_are_bounded() -> Result<()> {
        // Spark's width is ceil(2 / eps) and its depth ceil(-ln(1 - confidence) / ln 2).
        let sketch = SparkCountMinSketch::new(0.01, 0.99, 0)?;
        assert_eq!((sketch.depth, sketch.width), (7, 200));
        for (eps, confidence) in [
            (1e-12, 0.99),
            (1e-9, 0.5),
            (1e-8, 0.99),
            (f64::MIN_POSITIVE, 0.5),
            (5e-324, 0.5),
        ] {
            let Err(error) = SparkCountMinSketch::new(eps, confidence, 0) else {
                return exec_err!("eps {eps} and confidence {confidence} made a sketch");
            };
            assert!(error.to_string().contains("use a larger eps"), "{error}");
        }
        Ok(())
    }

    #[test]
    fn sketches_round_trip() -> Result<()> {
        let mut sketch = SparkCountMinSketch::new(0.1, 0.9, 42)?;
        let values: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 2, 3, 3, 3]));
        sketch.update_from_array(&values)?;
        let bytes = sketch.serialize();
        let back = SparkCountMinSketch::deserialize(&bytes)?;
        assert_eq!(back.serialize(), bytes);
        assert_eq!(back.total_count, 6);
        Ok(())
    }

    #[test]
    fn forged_sizes_are_errors() -> Result<()> {
        let bytes = SparkCountMinSketch::new(0.1, 0.9, 42)?.serialize();
        for length in 0..bytes.len() {
            assert!(
                SparkCountMinSketch::deserialize(&bytes[..length]).is_err(),
                "{length} bytes"
            );
        }
        let mut longer = bytes.clone();
        longer.push(0);
        assert!(SparkCountMinSketch::deserialize(&longer).is_err());
        // A header that claims a table of 2^31 - 1 by 2^31 - 1 counts, with no table.
        let mut header = COUNT_MIN_SKETCH_VERSION.to_be_bytes().to_vec();
        header.extend_from_slice(&0_i64.to_be_bytes());
        header.extend_from_slice(&i32::MAX.to_be_bytes());
        header.extend_from_slice(&i32::MAX.to_be_bytes());
        let Err(error) = SparkCountMinSketch::deserialize(&header) else {
            return exec_err!("a header without a table made a sketch");
        };
        assert!(error.to_string().contains("cannot be 20 bytes"), "{error}");
        Ok(())
    }
}
