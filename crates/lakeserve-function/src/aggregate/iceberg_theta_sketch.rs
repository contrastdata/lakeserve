//! The theta sketch of a column's distinct values that Iceberg's statistics files hold
//! (`apache-datasketches-theta-v1`), as Iceberg's `compute_table_stats` builds it.
//!
//! Iceberg hashes each value's single-value binary serialization (`Conversions.toByteBuffer`):
//! 4 little-endian bytes for an int or date, 8 for a long, time or timestamp, the IEEE 754 bits of
//! a float or double, the UTF-8 bytes of a string, the minimal two's complement big-endian bytes
//! of a decimal's unscaled value, and the bytes themselves of binary, fixed and UUID values. Like
//! the sketches of DataSketches Java, empty values are not counted. Spark's `theta_sketch_agg`
//! hashes some types otherwise, so its sketches do not combine with Iceberg's.
//!
//! Of several arguments, the sketch counts the distinct combinations of their values, as
//! `GROUP BY` takes them, nulls included: each row hashes the serializations of its values, each
//! a marker byte (0 for a null, 1 otherwise) followed by the value's length (4 little-endian
//! bytes) and bytes. Such sketches are Lakeserve's own.

use std::fmt::Debug;

use arrow::array::{Array, ArrayRef, BinaryArray};
use arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::utils::{AggregateOrderSensitivity, format_state_name};
use datafusion::logical_expr::{Accumulator, AggregateUDFImpl, Signature, Volatility};
use datafusion_common::{DataFusionError, Result, ScalarValue, exec_err};
use datasketches::hash::value::raw_bytes;
use datasketches::theta::ThetaSketch;

use super::iceberg_value::{for_each_single_value, for_each_single_value_or_null, supported};
use crate::theta_sketch::{
    DEFAULT_LG_NOM_ENTRIES, compact_update_sketch_bytes, new_update_sketch, uncompressed_sketch,
    union_sketches,
};

const NAME: &str = "iceberg_theta_sketch";

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct IcebergThetaSketchFunction {
    signature: Signature,
}

impl Default for IcebergThetaSketchFunction {
    fn default() -> Self {
        Self::new()
    }
}

impl IcebergThetaSketchFunction {
    pub fn new() -> Self {
        Self {
            signature: Signature::variadic_any(Volatility::Immutable),
        }
    }
}

impl AggregateUDFImpl for IcebergThetaSketchFunction {
    fn name(&self) -> &str {
        NAME
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn order_sensitivity(&self) -> AggregateOrderSensitivity {
        AggregateOrderSensitivity::Insensitive
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        match arg_types {
            [] => exec_err!("{NAME} takes at least one argument"),
            types => match types.iter().find(|data_type| !supported(data_type)) {
                Some(data_type) => exec_err!("{NAME} does not support input type {data_type}"),
                None => Ok(DataType::Binary),
            },
        }
    }

    fn accumulator(&self, _acc_args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        Ok(Box::new(IcebergThetaSketchAccumulator::new()?))
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        Ok(vec![
            Field::new(
                format_state_name(args.name, "sketch"),
                DataType::Binary,
                true,
            )
            .into(),
        ])
    }
}

/// The nominal entries of Iceberg's sketches, as DataSketches Java builds them by default.
pub(super) const LG_NOM_ENTRIES: u8 = DEFAULT_LG_NOM_ENTRIES as u8;

#[derive(Debug)]
pub(super) struct IcebergThetaSketchAccumulator {
    sketch: ThetaSketch,
    /// The union of the partial sketches merged into this one.
    merged: Option<Vec<u8>>,
    scratch: Vec<u8>,
}

impl IcebergThetaSketchAccumulator {
    pub(super) fn new() -> Result<Self> {
        Ok(Self {
            sketch: new_update_sketch(LG_NOM_ENTRIES)?,
            merged: None,
            scratch: Vec::with_capacity(16),
        })
    }

    /// Adds a value, as its Iceberg single-value serialization. An empty value (an empty string)
    /// is not hashed, as Iceberg Java does not hash it.
    pub(super) fn update_value(&mut self, bytes: &[u8]) {
        update(&mut self.sketch, bytes);
    }

    fn bytes(&self) -> Result<Vec<u8>> {
        let own = compact_update_sketch_bytes(&self.sketch, LG_NOM_ENTRIES)?;
        match &self.merged {
            Some(merged) => {
                union_sketches([merged.as_slice(), own.as_slice()], LG_NOM_ENTRIES, NAME)
            }
            None => Ok(own),
        }
    }
}

impl IcebergThetaSketchAccumulator {
    /// Counts the combinations of the values of `values`, row by row.
    pub(super) fn update_combinations(&mut self, values: &[ArrayRef]) -> Result<()> {
        let rows = values.first().map_or(0, |values| values.len());
        let mut encoded = Vec::with_capacity(values.len());
        let mut scratch = std::mem::take(&mut self.scratch);
        let mut result = Ok(());
        for column in values {
            // Each row's serialization of this column's value, in one buffer.
            let mut bytes = Vec::new();
            let mut ends = Vec::with_capacity(rows);
            let visited = for_each_single_value_or_null(column, &mut scratch, |value| {
                match value {
                    Some(value) => {
                        bytes.push(1);
                        bytes.extend_from_slice(&(value.len() as u32).to_le_bytes());
                        bytes.extend_from_slice(value);
                    }
                    None => bytes.push(0),
                }
                ends.push(bytes.len());
            });
            if let Err(error) = visited {
                result = Err(error);
                break;
            }
            encoded.push((bytes, ends));
        }
        self.scratch = scratch;
        result.map_err(|error| DataFusionError::Execution(format!("{NAME}: {error}")))?;
        if encoded.iter().any(|(_, ends)| ends.len() != rows) {
            return exec_err!("{NAME}: arguments of different lengths");
        }
        let mut row = Vec::new();
        for index in 0..rows {
            row.clear();
            for (bytes, ends) in &encoded {
                let start = if index == 0 { 0 } else { ends[index - 1] };
                row.extend_from_slice(&bytes[start..ends[index]]);
            }
            update(&mut self.sketch, &row);
        }
        Ok(())
    }
}

impl Accumulator for IcebergThetaSketchAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        if values.len() > 1 {
            return self.update_combinations(values);
        }
        let mut scratch = std::mem::take(&mut self.scratch);
        let sketch = &mut self.sketch;
        let result = for_each_single_value(&values[0], &mut scratch, |bytes| update(sketch, bytes));
        self.scratch = scratch;
        result.map_err(|error| DataFusionError::Execution(format!("{NAME}: {error}")))
    }

    /// The sketch uncompressed, as Iceberg Java writes it (`CompactSketch.toByteArray`); the
    /// partial states stay compressed.
    fn evaluate(&mut self) -> Result<ScalarValue> {
        Ok(ScalarValue::Binary(Some(uncompressed_sketch(
            &self.bytes()?,
            NAME,
        )?)))
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self)
            + self.sketch.estimated_size()
            + self.merged.as_ref().map_or(0, Vec::capacity)
            + self.scratch.capacity()
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![ScalarValue::Binary(Some(self.bytes()?))])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        if matches!(states[0].data_type(), DataType::Null) {
            return Ok(());
        }
        let states = states[0]
            .as_any()
            .downcast_ref::<BinaryArray>()
            .ok_or_else(|| DataFusionError::Internal(format!("{NAME} state must be binary")))?;
        let mut sketches = states.iter().flatten().collect::<Vec<_>>();
        if sketches.is_empty() {
            return Ok(());
        }
        if let Some(merged) = &self.merged {
            sketches.push(merged.as_slice());
        }
        self.merged = Some(union_sketches(sketches, LG_NOM_ENTRIES, NAME)?);
        Ok(())
    }
}

/// The distinct values that a sketch this function returned estimates.
pub fn estimate(sketch: &[u8]) -> Result<f64> {
    datasketches::theta::CompactThetaSketch::deserialize(sketch)
        .map(|sketch| sketch.estimate())
        .map_err(|error| DataFusionError::Execution(format!("invalid theta sketch: {error}")))
}

/// Adds a value, as its Iceberg single-value serialization, to `sketch`. An empty value (an empty
/// string) is not hashed, as Iceberg Java does not hash it.
///
/// The sketch keeps a value only if its hash is below theta, which most values of a column of
/// many distinct values are not once the sketch holds its nominal entries. The hash is computed
/// here first, in one pass over the value, and the sketch, which hashes the value again through
/// a streaming hasher, sees only the values it may keep: as DataSketches screens them, at a
/// fraction of the cost.
fn update(sketch: &mut ThetaSketch, bytes: &[u8]) {
    if bytes.is_empty() {
        return;
    }
    if !sketch.is_empty() {
        let hash = theta_hash(bytes);
        if hash == 0 || hash >= sketch.theta64() {
            return;
        }
    }
    sketch.update(raw_bytes::from_slice(bytes));
}

/// The seed of the hashes of DataSketches' theta sketches (its `DEFAULT_UPDATE_SEED`), which
/// Iceberg's statistics files use.
const THETA_SEED: u64 = 9001;

/// The hash that a theta sketch keeps of a value: the first half of the value's MurmurHash3
/// x64 128-bit hash with DataSketches' seed, shifted right by one, as `ThetaSketch::update` of
/// its raw bytes computes it.
fn theta_hash(bytes: &[u8]) -> u64 {
    const C1: u64 = 0x87c3_7b91_1142_53d5;
    const C2: u64 = 0x4cf5_ad43_2745_937f;
    let fmix = |mut k: u64| {
        k ^= k >> 33;
        k = k.wrapping_mul(0xff51_afd7_ed55_8ccd);
        k ^= k >> 33;
        k = k.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
        k ^ (k >> 33)
    };
    let mix1 = |k: u64| k.wrapping_mul(C1).rotate_left(31).wrapping_mul(C2);
    let mix2 = |k: u64| k.wrapping_mul(C2).rotate_left(33).wrapping_mul(C1);
    // A little-endian word of up to 8 bytes, without a copy of a slice of unknown length.
    let word = |bytes: &[u8]| match <[u8; 8]>::try_from(bytes) {
        Ok(word) => u64::from_le_bytes(word),
        Err(_) => bytes
            .iter()
            .rev()
            .fold(0, |word, byte| (word << 8) | u64::from(*byte)),
    };
    let (mut h1, mut h2) = (THETA_SEED, THETA_SEED);
    let (blocks, tail) = bytes.as_chunks::<16>();
    for block in blocks {
        h1 ^= mix1(word(&block[..8]));
        h1 = h1
            .rotate_left(27)
            .wrapping_add(h2)
            .wrapping_mul(5)
            .wrapping_add(0x52dc_e729);
        h2 ^= mix2(word(&block[8..]));
        h2 = h2
            .rotate_left(31)
            .wrapping_add(h1)
            .wrapping_mul(5)
            .wrapping_add(0x3849_5ab5);
    }
    if tail.len() > 8 {
        h2 ^= mix2(word(&tail[8..]));
    }
    if !tail.is_empty() {
        h1 ^= mix1(word(&tail[..tail.len().min(8)]));
    }
    let length = bytes.len() as u64;
    h1 ^= length;
    h2 ^= length;
    h1 = h1.wrapping_add(h2);
    h2 = h2.wrapping_add(h1);
    h1 = fmix(h1);
    h2 = fmix(h2);
    h1.wrapping_add(h2) >> 1
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{Decimal128Array, Int32Array, StringArray};
    use datasketches::theta::CompactThetaSketch;

    use super::*;

    #[test]
    fn hashes_are_those_the_sketch_computes() {
        // Every tail length, and more than one block.
        for length in 1..=40 {
            let bytes = (0..length)
                .map(|i| (i * 37 + length) as u8)
                .collect::<Vec<_>>();
            let mut sketch = new_update_sketch(LG_NOM_ENTRIES).unwrap();
            sketch.update(raw_bytes::from_slice(&bytes));
            let hashes = sketch.iter().map(|entry| entry.hash()).collect::<Vec<_>>();
            assert_eq!(hashes, vec![theta_hash(&bytes)], "length {length}");
        }
    }

    #[test]
    fn screened_values_leave_the_sketch_as_it_would_be() {
        let mut screened = new_update_sketch(LG_NOM_ENTRIES).unwrap();
        let mut direct = new_update_sketch(LG_NOM_ENTRIES).unwrap();
        for i in 0..200_000_u64 {
            let bytes = if i % 2 == 0 {
                i.to_le_bytes().to_vec()
            } else {
                format!("value {i}").into_bytes()
            };
            update(&mut screened, &bytes);
            direct.update(raw_bytes::from_slice(&bytes));
        }
        assert_eq!(
            compact_update_sketch_bytes(&screened, LG_NOM_ENTRIES).unwrap(),
            compact_update_sketch_bytes(&direct, LG_NOM_ENTRIES).unwrap()
        );
    }

    fn sketch(values: ArrayRef) -> CompactThetaSketch {
        let mut accumulator = IcebergThetaSketchAccumulator {
            sketch: new_update_sketch(LG_NOM_ENTRIES).unwrap(),
            merged: None,
            scratch: vec![],
        };
        accumulator.update_batch(&[values]).unwrap();
        let ScalarValue::Binary(bytes) = accumulator.evaluate().unwrap() else {
            unreachable!("the sketch is binary");
        };
        CompactThetaSketch::deserialize(&bytes.unwrap()).unwrap()
    }

    #[test]
    fn ints_hash_four_bytes_unlike_spark() {
        let iceberg = sketch(Arc::new(Int32Array::from(vec![1, 2, 3])));
        let mut expected = new_update_sketch(LG_NOM_ENTRIES).unwrap();
        for v in [1_i32, 2, 3] {
            expected.update(raw_bytes::from_slice(&v.to_le_bytes()));
        }
        let mut hashes = iceberg.iter().map(|e| e.hash()).collect::<Vec<_>>();
        let mut want = expected.iter().map(|e| e.hash()).collect::<Vec<_>>();
        hashes.sort_unstable();
        want.sort_unstable();
        assert_eq!(hashes, want);
    }

    #[test]
    fn counts_distinct_values_and_skips_nulls_and_empty_strings() {
        let values = StringArray::from(vec![Some("a"), Some("b"), None, Some(""), Some("a")]);
        assert_eq!(sketch(Arc::new(values)).estimate(), 2.0);
        let decimals = Decimal128Array::from(vec![Some(100), Some(-100), Some(100)])
            .with_precision_and_scale(10, 2)
            .unwrap();
        assert_eq!(sketch(Arc::new(decimals)).estimate(), 2.0);
    }

    #[test]
    fn sketches_of_several_columns_count_their_combinations_with_nulls() {
        let mut accumulator = IcebergThetaSketchAccumulator {
            sketch: new_update_sketch(LG_NOM_ENTRIES).unwrap(),
            merged: None,
            scratch: vec![],
        };
        // (1, a), (1, b), (2, a), (1, a), (null, a), (1, null), (null, null), (null, null): 6
        // combinations; and ("", "1") and ("1", ""), which do not run together, 2 more.
        let a: ArrayRef = Arc::new(Int32Array::from(vec![
            Some(1),
            Some(1),
            Some(2),
            Some(1),
            None,
            Some(1),
            None,
            None,
        ]));
        let b: ArrayRef = Arc::new(StringArray::from(vec![
            Some("a"),
            Some("b"),
            Some("a"),
            Some("a"),
            Some("a"),
            None,
            None,
            None,
        ]));
        accumulator.update_batch(&[a, b]).unwrap();
        let x: ArrayRef = Arc::new(StringArray::from(vec!["", "1"]));
        let y: ArrayRef = Arc::new(StringArray::from(vec!["1", ""]));
        accumulator.update_batch(&[x, y]).unwrap();
        let ScalarValue::Binary(Some(bytes)) = accumulator.evaluate().unwrap() else {
            unreachable!("the sketch is binary");
        };
        assert_eq!(estimate(&bytes).unwrap(), 8.0);
    }

    #[test]
    fn sketches_are_uncompressed_as_iceberg_java_writes_them() {
        let mut accumulator = IcebergThetaSketchAccumulator {
            sketch: new_update_sketch(LG_NOM_ENTRIES).unwrap(),
            merged: None,
            scratch: vec![],
        };
        // Enough values that the sketch estimates.
        let values: ArrayRef = Arc::new(Int32Array::from_iter_values(0..100_000));
        accumulator.update_batch(&[values]).unwrap();
        let ScalarValue::Binary(Some(bytes)) = accumulator.evaluate().unwrap() else {
            unreachable!("the sketch is binary");
        };
        // Three preamble longs, serial version 3, the theta family; then the retained hashes.
        assert_eq!(&bytes[..3], &[3, 3, 3]);
        let retained = u32::from_le_bytes(bytes[8..12].try_into().unwrap()) as usize;
        assert_eq!(bytes.len(), 24 + 8 * retained);
        let estimate = CompactThetaSketch::deserialize(&bytes).unwrap().estimate();
        assert!((estimate - 100_000.0).abs() < 5_000.0, "{estimate}");
    }

    #[test]
    fn merged_partial_sketches_estimate_the_union() {
        let accumulate = |range: std::ops::Range<i32>| {
            let mut accumulator = IcebergThetaSketchAccumulator {
                sketch: new_update_sketch(LG_NOM_ENTRIES).unwrap(),
                merged: None,
                scratch: vec![],
            };
            let values: ArrayRef = Arc::new(Int32Array::from_iter_values(range));
            accumulator.update_batch(&[values]).unwrap();
            accumulator.state().unwrap().remove(0).to_array().unwrap()
        };
        let mut total = IcebergThetaSketchAccumulator {
            sketch: new_update_sketch(LG_NOM_ENTRIES).unwrap(),
            merged: None,
            scratch: vec![],
        };
        total.merge_batch(&[accumulate(0..1000)]).unwrap();
        total.merge_batch(&[accumulate(500..1500)]).unwrap();
        let ScalarValue::Binary(bytes) = total.evaluate().unwrap() else {
            unreachable!("the sketch is binary");
        };
        assert_eq!(
            CompactThetaSketch::deserialize(&bytes.unwrap())
                .unwrap()
                .estimate(),
            1500.0
        );
    }
}
