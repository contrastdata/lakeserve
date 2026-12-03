//! Spark's `kll_sketch_*` functions over KLL sketches of BIGINT, FLOAT and DOUBLE values, kept in
//! the binary form of `datasketches-java`.
//!
//! * `kll_sketch_agg_<type>(value[, k])` and `kll_merge_agg_<type>(sketch[, k])`: aggregates.
//! * `kll_sketch_get_quantile_<type>`, `kll_sketch_get_rank_<type>`, `kll_sketch_get_n_<type>`,
//!   `kll_sketch_merge_<type>` and `kll_sketch_to_string_<type>`: functions of sketches.
//!
//! <https://github.com/apache/spark/blob/v4.1.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/aggregate/kllAggregates.scala>

use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BinaryArray, Float64Array, Int64Array, ListArray, StringArray,
};
use datafusion::arrow::buffer::OffsetBuffer;
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{
    DataType, Field, FieldRef, Float32Type, Float64Type, Int64Type,
};
use datafusion_common::{Result, ScalarValue, exec_err, plan_err};
use datafusion_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion_expr::{
    Accumulator, AggregateUDFImpl, ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature,
    Volatility,
};

use crate::aggregate::utils::constant_argument;
use crate::kll::{DEFAULT_K, KllItem, KllSketch, MAX_K, MIN_K};

/// The item type of a sketch, in a function's name.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum KllType {
    Bigint,
    Float,
    Double,
}

impl KllType {
    fn suffix(self) -> &'static str {
        match self {
            Self::Bigint => "bigint",
            Self::Float => "float",
            Self::Double => "double",
        }
    }

    fn data_type(self) -> DataType {
        match self {
            Self::Bigint => DataType::Int64,
            Self::Float => DataType::Float32,
            Self::Double => DataType::Float64,
        }
    }

    /// Whether `kll_sketch_agg_<type>` takes values of a type, as Spark's `inputTypes`.
    fn accepts(self, data_type: &DataType) -> bool {
        match self {
            Self::Bigint => matches!(
                data_type,
                DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
            ),
            Self::Float => matches!(data_type, DataType::Float32),
            Self::Double => matches!(data_type, DataType::Float32 | DataType::Float64),
        }
    }
}

/// A sketch of any of the three item types.
#[derive(Debug, Clone)]
enum AnySketch {
    Bigint(KllSketch<i64>),
    Float(KllSketch<f32>),
    Double(KllSketch<f64>),
}

macro_rules! each {
    ($sketch:expr, $s:ident => $body:expr) => {
        match $sketch {
            AnySketch::Bigint($s) => $body,
            AnySketch::Float($s) => $body,
            AnySketch::Double($s) => $body,
        }
    };
}

fn invalid_buffer(function: &str) -> datafusion_common::DataFusionError {
    datafusion_common::DataFusionError::Execution(format!(
        "[KLL_INVALID_INPUT_SKETCH_BUFFER] Invalid call to `{function}`; only valid KLL sketch buffers are supported as inputs (such as those produced by the `kll_sketch_agg` function)."
    ))
}

impl AnySketch {
    fn new(kind: KllType, k: u16) -> Self {
        match kind {
            KllType::Bigint => Self::Bigint(KllSketch::new(k)),
            KllType::Float => Self::Float(KllSketch::new(k)),
            KllType::Double => Self::Double(KllSketch::new(k)),
        }
    }

    fn from_bytes(kind: KllType, bytes: &[u8], function: &str) -> Result<Self> {
        let sketch = match kind {
            KllType::Bigint => KllSketch::from_bytes(bytes).map(Self::Bigint),
            KllType::Float => KllSketch::from_bytes(bytes).map(Self::Float),
            KllType::Double => KllSketch::from_bytes(bytes).map(Self::Double),
        };
        sketch.map_err(|_| invalid_buffer(function))
    }

    fn to_bytes(&self) -> Vec<u8> {
        each!(self, s => s.to_bytes())
    }

    fn k(&self) -> u16 {
        each!(self, s => s.k())
    }

    fn n(&self) -> u64 {
        each!(self, s => s.n())
    }

    fn summary(&self) -> String {
        each!(self, s => s.summary())
    }

    fn update(&mut self, values: &ArrayRef) -> Result<()> {
        match self {
            Self::Bigint(s) => {
                let values = cast(values, &DataType::Int64)?;
                values
                    .as_primitive::<Int64Type>()
                    .iter()
                    .flatten()
                    .for_each(|v| s.update(v));
            }
            Self::Float(s) => {
                let values = cast(values, &DataType::Float32)?;
                values
                    .as_primitive::<Float32Type>()
                    .iter()
                    .flatten()
                    .for_each(|v| s.update(v));
            }
            Self::Double(s) => {
                let values = cast(values, &DataType::Float64)?;
                values
                    .as_primitive::<Float64Type>()
                    .iter()
                    .flatten()
                    .for_each(|v| s.update(v));
            }
        }
        Ok(())
    }

    fn merge(&mut self, other: &AnySketch) -> Result<()> {
        match (self, other) {
            (Self::Bigint(a), Self::Bigint(b)) => a.merge(b),
            (Self::Float(a), Self::Float(b)) => a.merge(b),
            (Self::Double(a), Self::Double(b)) => a.merge(b),
            _ => return exec_err!("cannot merge KLL sketches of different item types"),
        }
        Ok(())
    }

    /// The quantiles at normalized `ranks`, as an array of the item type.
    fn quantiles(&self, ranks: &[f64]) -> ArrayRef {
        fn values<T: KllItem>(s: &KllSketch<T>, ranks: &[f64]) -> Vec<Option<T>> {
            s.quantiles(ranks)
        }
        match self {
            Self::Bigint(s) => Arc::new(Int64Array::from(values(s, ranks))),
            Self::Float(s) => Arc::new(datafusion::arrow::array::Float32Array::from(values(
                s, ranks,
            ))),
            Self::Double(s) => Arc::new(Float64Array::from(values(s, ranks))),
        }
    }

    /// The normalized ranks of the items in `quantiles`, an array of the item type.
    fn ranks(&self, quantiles: &ArrayRef) -> Result<Vec<Option<f64>>> {
        Ok(match self {
            Self::Bigint(s) => {
                let q = cast(quantiles, &DataType::Int64)?;
                let q: Vec<i64> = q.as_primitive::<Int64Type>().values().to_vec();
                s.ranks(&q)
            }
            Self::Float(s) => {
                let q = cast(quantiles, &DataType::Float32)?;
                let q: Vec<f32> = q.as_primitive::<Float32Type>().values().to_vec();
                s.ranks(&q)
            }
            Self::Double(s) => {
                let q = cast(quantiles, &DataType::Float64)?;
                let q: Vec<f64> = q.as_primitive::<Float64Type>().values().to_vec();
                s.ranks(&q)
            }
        })
    }
}

/// The `k` argument: a constant from 8 to 65535, by default 200.
fn k_argument(
    expr: Option<&Arc<dyn datafusion::physical_expr::PhysicalExpr>>,
    function: &str,
) -> Result<Option<u16>> {
    let Some(expr) = expr else {
        return Ok(None);
    };
    let k = match constant_argument(expr, function, "k")?.cast_to(&DataType::Int64)? {
        ScalarValue::Int64(Some(k)) => k,
        _ => return exec_err!("{function}: the k parameter cannot be NULL"),
    };
    if !(i64::from(MIN_K)..=i64::from(MAX_K)).contains(&k) {
        return exec_err!(
            "[KLL_SKETCH_K_OUT_OF_RANGE] For function `{function}`, the k parameter must be between {MIN_K} and {MAX_K} (inclusive), but got {k}."
        );
    }
    Ok(Some(k as u16))
}

fn binary_state(name: &str) -> Vec<FieldRef> {
    vec![Arc::new(Field::new(
        format!("{name}[sketch]"),
        DataType::Binary,
        true,
    ))]
}

/// `kll_sketch_agg_<type>(value[, k])` (`merge` false) and `kll_merge_agg_<type>(sketch[, k])`.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkKllAggregate {
    signature: Signature,
    kind: KllType,
    merge: bool,
    name: String,
}

impl SparkKllAggregate {
    pub fn sketch(kind: KllType) -> Self {
        Self::new(kind, false)
    }

    pub fn merge(kind: KllType) -> Self {
        Self::new(kind, true)
    }

    fn new(kind: KllType, merge: bool) -> Self {
        let prefix = if merge {
            "kll_merge_agg"
        } else {
            "kll_sketch_agg"
        };
        Self {
            signature: Signature::user_defined(Volatility::Volatile),
            kind,
            merge,
            name: format!("{prefix}_{}", kind.suffix()),
        }
    }

    pub fn kind(&self) -> KllType {
        self.kind
    }

    pub fn is_merge(&self) -> bool {
        self.merge
    }
}

impl AggregateUDFImpl for SparkKllAggregate {
    fn name(&self) -> &str {
        &self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Binary)
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let Some((value, rest)) = arg_types.split_first() else {
            return plan_err!("{} takes 1 or 2 arguments", self.name);
        };
        let value = if self.merge {
            match value {
                DataType::Binary
                | DataType::LargeBinary
                | DataType::BinaryView
                | DataType::Null => DataType::Binary,
                other => {
                    return plan_err!("{}: the sketch must be a BINARY, not {other}", self.name);
                }
            }
        } else if self.kind.accepts(value) || *value == DataType::Null {
            value.clone()
        } else {
            return plan_err!(
                "{}: the first parameter requires the {} type, not {value}",
                self.name,
                self.kind.data_type()
            );
        };
        if rest.len() > 1 || rest.iter().any(|t| !t.is_integer() && *t != DataType::Null) {
            return plan_err!("{} takes a value and an integer k", self.name);
        }
        Ok(std::iter::once(value)
            .chain(rest.iter().map(|_| DataType::Int64))
            .collect())
    }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let k = k_argument(args.exprs.get(1), &self.name)?;
        Ok(Box::new(KllAccumulator {
            sketch: (!self.merge || k.is_some())
                .then(|| AnySketch::new(self.kind, k.unwrap_or(DEFAULT_K))),
            kind: self.kind,
            merge: self.merge,
            name: self.name.clone(),
        }))
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        Ok(binary_state(args.name))
    }
}

#[derive(Debug)]
struct KllAccumulator {
    /// The sketch; for a merge without `k`, created from the first sketch merged.
    sketch: Option<AnySketch>,
    kind: KllType,
    merge: bool,
    name: String,
}

impl KllAccumulator {
    fn merge_bytes(&mut self, bytes: &[u8]) -> Result<()> {
        let other = AnySketch::from_bytes(self.kind, bytes, &self.name)?;
        match &mut self.sketch {
            Some(sketch) => sketch.merge(&other),
            None => {
                let mut sketch = AnySketch::new(self.kind, other.k());
                sketch.merge(&other)?;
                self.sketch = Some(sketch);
                Ok(())
            }
        }
    }

    fn current(&self) -> AnySketch {
        self.sketch
            .clone()
            .unwrap_or_else(|| AnySketch::new(self.kind, DEFAULT_K))
    }
}

impl Accumulator for KllAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        if self.merge {
            let sketches = cast(&values[0], &DataType::Binary)?;
            for bytes in sketches.as_binary::<i32>().iter().flatten() {
                self.merge_bytes(bytes)?;
            }
            Ok(())
        } else {
            match &mut self.sketch {
                Some(sketch) => sketch.update(&values[0]),
                None => exec_err!("{}: no sketch to update", self.name),
            }
        }
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        for bytes in states[0].as_binary::<i32>().iter().flatten() {
            self.merge_bytes(bytes)?;
        }
        Ok(())
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![ScalarValue::Binary(
            self.sketch.as_ref().map(AnySketch::to_bytes),
        )])
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        Ok(ScalarValue::Binary(Some(self.current().to_bytes())))
    }

    fn size(&self) -> usize {
        size_of_val(self) + self.sketch.as_ref().map_or(0, |s| s.to_bytes().len())
    }
}

/// What a function of a sketch gives.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum KllOperation {
    Quantile,
    Rank,
    N,
    Merge,
    ToString,
}

/// `kll_sketch_<operation>_<type>(sketch, ...)`.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkKllFunction {
    signature: Signature,
    kind: KllType,
    operation: KllOperation,
    name: String,
}

impl SparkKllFunction {
    pub fn new(kind: KllType, operation: KllOperation) -> Self {
        let operation_name = match operation {
            KllOperation::Quantile => "get_quantile",
            KllOperation::Rank => "get_rank",
            KllOperation::N => "get_n",
            KllOperation::Merge => "merge",
            KllOperation::ToString => "to_string",
        };
        Self {
            signature: Signature::user_defined(if operation == KllOperation::Merge {
                Volatility::Volatile
            } else {
                Volatility::Immutable
            }),
            kind,
            operation,
            name: format!("kll_sketch_{operation_name}_{}", kind.suffix()),
        }
    }

    pub fn kind(&self) -> KllType {
        self.kind
    }

    pub fn operation(&self) -> KllOperation {
        self.operation
    }
}

fn is_list(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::List(_) | DataType::LargeList(_) | DataType::FixedSizeList(..)
    )
}

impl ScalarUDFImpl for SparkKllFunction {
    fn name(&self) -> &str {
        &self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        let array_of = |t: DataType| DataType::List(Arc::new(Field::new("item", t, true)));
        let listed = arg_types.get(1).is_some_and(is_list);
        Ok(match self.operation {
            KllOperation::Quantile if listed => array_of(self.kind.data_type()),
            KllOperation::Quantile => self.kind.data_type(),
            KllOperation::Rank if listed => array_of(DataType::Float64),
            KllOperation::Rank => DataType::Float64,
            KllOperation::N => DataType::Int64,
            KllOperation::Merge => DataType::Binary,
            KllOperation::ToString => DataType::Utf8,
        })
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let arity = match self.operation {
            KllOperation::N | KllOperation::ToString => 1,
            _ => 2,
        };
        if arg_types.len() != arity {
            return plan_err!("{} takes {arity} arguments", self.name);
        }
        let mut types = vec![DataType::Binary];
        if arity == 2 {
            let second = match self.operation {
                KllOperation::Merge => DataType::Binary,
                KllOperation::Quantile => DataType::Float64,
                _ => self.kind.data_type(),
            };
            types.push(if is_list(&arg_types[1]) {
                DataType::List(Arc::new(Field::new("item", second, true)))
            } else {
                second
            });
        }
        Ok(types)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let rows = args.number_rows;
        let arrays = args
            .args
            .iter()
            .map(|a| a.to_array(rows))
            .collect::<Result<Vec<_>>>()?;
        let sketches = arrays[0].as_binary::<i32>();
        let sketch_at = |i: usize| -> Result<Option<AnySketch>> {
            if sketches.is_null(i) {
                return Ok(None);
            }
            AnySketch::from_bytes(self.kind, sketches.value(i), &self.name).map(Some)
        };
        let result: ArrayRef = match self.operation {
            KllOperation::N => Arc::new(
                (0..rows)
                    .map(|i| Ok(sketch_at(i)?.map(|s| s.n() as i64)))
                    .collect::<Result<Int64Array>>()?,
            ),
            KllOperation::ToString => Arc::new(
                (0..rows)
                    .map(|i| Ok(sketch_at(i)?.map(|s| s.summary())))
                    .collect::<Result<StringArray>>()?,
            ),
            KllOperation::Merge => {
                let others = arrays[1].as_binary::<i32>();
                Arc::new(
                    (0..rows)
                        .map(|i| {
                            let Some(mut sketch) = sketch_at(i)? else {
                                return Ok(None);
                            };
                            if others.is_null(i) {
                                return Ok(None);
                            }
                            let other =
                                AnySketch::from_bytes(self.kind, others.value(i), &self.name)?;
                            sketch.merge(&other)?;
                            Ok(Some(sketch.to_bytes()))
                        })
                        .collect::<Result<BinaryArray>>()?,
                )
            }
            KllOperation::Quantile | KllOperation::Rank => self.query(&arrays, rows, &sketch_at)?,
        };
        Ok(ColumnarValue::Array(result))
    }
}

impl SparkKllFunction {
    /// Quantiles or ranks per row, of one value or of an array of them.
    fn query(
        &self,
        arrays: &[ArrayRef],
        rows: usize,
        sketch_at: &dyn Fn(usize) -> Result<Option<AnySketch>>,
    ) -> Result<ArrayRef> {
        let listed = is_list(arrays[1].data_type());
        let mut values: Vec<ScalarValue> = Vec::with_capacity(rows);
        let null = ScalarValue::try_from(
            &self.return_type(&[DataType::Binary, arrays[1].data_type().clone()])?,
        )?;
        for i in 0..rows {
            let sketch = sketch_at(i)?;
            let (Some(sketch), true) = (sketch, arrays[1].is_valid(i)) else {
                values.push(null.clone());
                continue;
            };
            if sketch.n() == 0 {
                return Err(invalid_buffer(&self.name));
            }
            let arguments: ArrayRef = if listed {
                arrays[1].as_list::<i32>().value(i)
            } else {
                arrays[1].slice(i, 1)
            };
            let answers: ArrayRef = match self.operation {
                KllOperation::Quantile => {
                    let ranks = cast(&arguments, &DataType::Float64)?;
                    let ranks: Vec<f64> = ranks.as_primitive::<Float64Type>().values().to_vec();
                    if ranks.iter().any(|r| !(0.0..=1.0).contains(r)) {
                        return exec_err!(
                            "[KLL_SKETCH_INVALID_QUANTILE_RANGE] For function `{}`, the quantile value must be between 0.0 and 1.0 (inclusive).",
                            self.name
                        );
                    }
                    sketch.quantiles(&ranks)
                }
                _ => Arc::new(Float64Array::from(sketch.ranks(&arguments)?)),
            };
            values.push(if listed {
                let field = Arc::new(Field::new("item", answers.data_type().clone(), true));
                ScalarValue::List(Arc::new(ListArray::try_new(
                    field,
                    OffsetBuffer::from_lengths([answers.len()]),
                    answers,
                    None,
                )?))
            } else {
                ScalarValue::try_from_array(&answers, 0)?
            });
        }
        if values.is_empty() {
            return null.to_array_of_size(0);
        }
        ScalarValue::iter_to_array(values)
    }
}
