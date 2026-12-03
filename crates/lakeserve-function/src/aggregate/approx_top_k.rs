//! Spark's `approx_top_k` family: the most frequent items of a column, counted in a frequent-items
//! sketch as Spark's `ApproxTopK*` count them, NULLs counted beside it.
//!
//! * `approx_top_k(expr[, k[, maxItemsTracked]])`: the top `k` items and their counts.
//! * `approx_top_k_accumulate(expr[, maxItemsTracked])`: the sketch as a state.
//! * `approx_top_k_combine(state[, maxItemsTracked])`: states merged into one.
//! * `approx_top_k_estimate(state[, k])`: the top `k` items of a state.
//!
//! A state is Spark's struct of the serialized sketch (with the NULL count after it), the number
//! of items tracked, a NULL of the item type and the DDL of that type.
//! <https://github.com/apache/spark/blob/v4.1.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/aggregate/ApproxTopKAggregates.scala>

use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BinaryArray, BooleanArray, Int32Array, Int64Array, ListArray,
    StringArray, StructArray, new_null_array,
};
use datafusion::arrow::buffer::OffsetBuffer;
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{
    DataType, Date32Type, Decimal128Type, Field, FieldRef, Fields, Float32Type, Float64Type,
    Int8Type, Int16Type, Int32Type, Int64Type, TimeUnit,
};
use datafusion::physical_expr::PhysicalExpr;
use datafusion_common::{
    DataFusionError, Result, ScalarValue, exec_datafusion_err, exec_err, plan_err,
};
use datafusion_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion_expr::{
    Accumulator, AggregateUDFImpl, ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature,
    Volatility,
};

use crate::aggregate::utils::constant_argument;
use crate::frequent_items::{ItemSerde, ItemsSketch, JavaItem};

pub const DEFAULT_K: i64 = 5;
pub const DEFAULT_MAX_ITEMS_TRACKED: i64 = 10_000;
const MAX_ITEMS_TRACKED_LIMIT: i64 = 1_000_000;
/// `approx_top_k_combine` without a size keeps the size of its states.
const KEEP_MAX_ITEMS_TRACKED: i64 = -1;

/// How Spark hands items of a type to the sketch, and names the type.
fn item_serde(data_type: &DataType) -> Result<ItemSerde> {
    Ok(match data_type {
        DataType::Boolean => ItemSerde::Booleans,
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Float32 => {
            ItemSerde::Numbers
        }
        DataType::Date32 => ItemSerde::Numbers,
        DataType::Int64 | DataType::Timestamp(TimeUnit::Microsecond, _) => ItemSerde::Longs,
        DataType::Float64 => ItemSerde::Doubles,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => ItemSerde::Strings,
        DataType::Decimal128(precision, scale) => ItemSerde::Decimals(*precision, *scale),
        DataType::Null => return plan_err!("approx_top_k: void columns are not supported"),
        other => return plan_err!("approx_top_k: {other} columns are not supported"),
    })
}

/// Spark's DDL of the item type, as `itemDataTypeDDL` holds it.
fn item_ddl(data_type: &DataType) -> Result<String> {
    let name = match data_type {
        DataType::Boolean => "BOOLEAN".to_string(),
        DataType::Int8 => "TINYINT".to_string(),
        DataType::Int16 => "SMALLINT".to_string(),
        DataType::Int32 => "INT".to_string(),
        DataType::Int64 => "BIGINT".to_string(),
        DataType::Float32 => "FLOAT".to_string(),
        DataType::Float64 => "DOUBLE".to_string(),
        DataType::Date32 => "DATE".to_string(),
        DataType::Timestamp(_, Some(_)) => "TIMESTAMP".to_string(),
        DataType::Timestamp(_, None) => "TIMESTAMP_NTZ".to_string(),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => "STRING".to_string(),
        DataType::Decimal128(p, s) => format!("DECIMAL({p},{s})"),
        other => return plan_err!("approx_top_k: {other} columns are not supported"),
    };
    Ok(format!("item {name} NOT NULL"))
}

/// The items of an array, as Spark's Java objects.
fn items_of(values: &ArrayRef) -> Result<Vec<Option<JavaItem>>> {
    let items = match values.data_type() {
        DataType::Boolean => values
            .as_boolean()
            .iter()
            .map(|v| v.map(JavaItem::Boolean))
            .collect(),
        DataType::Int8 => values
            .as_primitive::<Int8Type>()
            .iter()
            .map(|v| v.map(JavaItem::Byte))
            .collect(),
        DataType::Int16 => values
            .as_primitive::<Int16Type>()
            .iter()
            .map(|v| v.map(JavaItem::Short))
            .collect(),
        DataType::Int32 => values
            .as_primitive::<Int32Type>()
            .iter()
            .map(|v| v.map(JavaItem::Int))
            .collect(),
        DataType::Date32 => values
            .as_primitive::<Date32Type>()
            .iter()
            .map(|v| v.map(JavaItem::Int))
            .collect(),
        DataType::Int64 => values
            .as_primitive::<Int64Type>()
            .iter()
            .map(|v| v.map(JavaItem::Long))
            .collect(),
        DataType::Timestamp(..) => cast(values, &DataType::Int64)?
            .as_primitive::<Int64Type>()
            .iter()
            .map(|v| v.map(JavaItem::Long))
            .collect(),
        DataType::Float32 => values
            .as_primitive::<Float32Type>()
            .iter()
            .map(|v| v.map(JavaItem::Float))
            .collect(),
        DataType::Float64 => values
            .as_primitive::<Float64Type>()
            .iter()
            .map(|v| v.map(JavaItem::Double))
            .collect(),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => cast(values, &DataType::Utf8)?
            .as_string::<i32>()
            .iter()
            .map(|v| v.map(|s| JavaItem::String(s.to_string())))
            .collect(),
        DataType::Decimal128(_, scale) => values
            .as_primitive::<Decimal128Type>()
            .iter()
            .map(|v| v.map(|v| JavaItem::Decimal(v, *scale)))
            .collect(),
        other => return exec_err!("approx_top_k: {other} columns are not supported"),
    };
    Ok(items)
}

/// Items (NULL for the NULL row) as an array of `data_type`.
fn items_to_array(items: &[Option<&JavaItem>], data_type: &DataType) -> Result<ArrayRef> {
    macro_rules! primitive {
        ($array:ty, $variant:ident) => {
            Arc::new(
                items
                    .iter()
                    .map(|item| match item {
                        Some(JavaItem::$variant(v)) => Some(*v),
                        _ => None,
                    })
                    .collect::<$array>(),
            ) as ArrayRef
        };
    }
    Ok(match data_type {
        DataType::Boolean => Arc::new(
            items
                .iter()
                .map(|item| match item {
                    Some(JavaItem::Boolean(v)) => Some(*v),
                    _ => None,
                })
                .collect::<BooleanArray>(),
        ),
        DataType::Int8 => primitive!(datafusion::arrow::array::Int8Array, Byte),
        DataType::Int16 => primitive!(datafusion::arrow::array::Int16Array, Short),
        DataType::Int32 => primitive!(Int32Array, Int),
        DataType::Int64 => primitive!(Int64Array, Long),
        DataType::Float32 => primitive!(datafusion::arrow::array::Float32Array, Float),
        DataType::Float64 => primitive!(datafusion::arrow::array::Float64Array, Double),
        DataType::Date32 => cast(&primitive!(Int32Array, Int), data_type)?,
        DataType::Timestamp(..) => cast(&primitive!(Int64Array, Long), data_type)?,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
            let strings: StringArray = items
                .iter()
                .map(|item| match item {
                    Some(JavaItem::String(s)) => Some(s.as_str()),
                    _ => None,
                })
                .collect();
            cast(&(Arc::new(strings) as ArrayRef), data_type)?
        }
        DataType::Decimal128(p, s) => Arc::new(
            items
                .iter()
                .map(|item| match item {
                    Some(JavaItem::Decimal(v, _)) => Some(*v),
                    _ => None,
                })
                .collect::<datafusion::arrow::array::Decimal128Array>()
                .with_precision_and_scale(*p, *s)?,
        ),
        other => return exec_err!("approx_top_k: {other} columns are not supported"),
    })
}

/// Spark's `calMaxMapSize`: the power of 2 that tracks `max_items_tracked` at a load of 3/4.
fn max_map_size(max_items_tracked: i64) -> usize {
    let slots = (max_items_tracked as f64 / 0.75).ceil() as usize;
    slots.next_power_of_two().max(8)
}

fn check_max_items_tracked(function: &str, max_items_tracked: i64) -> Result<()> {
    if max_items_tracked <= 0 {
        return exec_err!(
            "[APPROX_TOP_K_NON_POSITIVE_ARG] The value of `maxItemsTracked` in `{function}` must be a positive integer, but got {max_items_tracked}."
        );
    }
    if max_items_tracked > MAX_ITEMS_TRACKED_LIMIT {
        return exec_err!(
            "[APPROX_TOP_K_MAX_ITEMS_TRACKED_EXCEEDS_LIMIT] The max items tracked `maxItemsTracked`({max_items_tracked}) of `{function}` should be less than or equal to {MAX_ITEMS_TRACKED_LIMIT}."
        );
    }
    Ok(())
}

fn check_k(function: &str, k: i64) -> Result<()> {
    if k <= 0 {
        return exec_err!(
            "[APPROX_TOP_K_NON_POSITIVE_ARG] The value of `k` in `{function}` must be a positive integer, but got {k}."
        );
    }
    Ok(())
}

/// An integer argument that must be a constant, or its default.
fn integer_argument(
    expr: Option<&Arc<dyn PhysicalExpr>>,
    function: &str,
    name: &str,
    default: i64,
) -> Result<i64> {
    let Some(expr) = expr else {
        return Ok(default);
    };
    match constant_argument(expr, function, name)?.cast_to(&DataType::Int64)? {
        ScalarValue::Int64(Some(v)) => Ok(v),
        _ => exec_err!(
            "[APPROX_TOP_K_NULL_ARG] The value of `{name}` in `{function}` cannot be NULL."
        ),
    }
}

/// A sketch and the NULLs beside it: Spark's `ApproxTopKAggregateBuffer`.
#[derive(Debug, Clone)]
struct TopKBuffer {
    sketch: ItemsSketch,
    null_count: i64,
}

impl TopKBuffer {
    fn new(max_items_tracked: i64) -> Result<Self> {
        Ok(Self {
            sketch: ItemsSketch::new(max_map_size(max_items_tracked))?,
            null_count: 0,
        })
    }

    fn update(&mut self, values: &ArrayRef) -> Result<()> {
        for item in items_of(values)? {
            match item {
                Some(item) => self.sketch.update(item, 1),
                None => self.null_count += 1,
            }
        }
        Ok(())
    }

    fn merge(&mut self, other: &TopKBuffer) {
        self.sketch.merge(&other.sketch);
        self.null_count = self.null_count.wrapping_add(other.null_count);
    }

    /// Spark's `serialize`: the sketch, then the NULL count.
    fn to_bytes(&self, serde: ItemSerde) -> Result<Vec<u8>> {
        let mut bytes = self.sketch.to_bytes(serde)?;
        bytes.extend_from_slice(&self.null_count.to_le_bytes());
        Ok(bytes)
    }

    fn from_bytes(bytes: &[u8], serde: ItemSerde) -> Result<Self> {
        let (sketch, used) = ItemsSketch::from_bytes(bytes, serde)?;
        let null_count = used
            .checked_add(8)
            .and_then(|end| bytes.get(used..end))
            .and_then(|b| <[u8; 8]>::try_from(b).ok())
            .map_or(0, i64::from_le_bytes);
        Ok(Self { sketch, null_count })
    }

    /// The top `k` items, the NULL row after the items counted at least as often.
    fn top(&self, k: i64, data_type: &DataType) -> Result<ScalarValue> {
        let k = usize::try_from(k).unwrap_or(0);
        let mut rows: Vec<(Option<&JavaItem>, i64)> = vec![];
        let frequent = self.sketch.frequent_items();
        let mut null_pending = self.null_count > 0;
        for row in &frequent {
            if null_pending && row.estimate < self.null_count {
                rows.push((None, self.null_count));
                null_pending = false;
            }
            rows.push((Some(&row.item), row.estimate));
        }
        if null_pending {
            rows.push((None, self.null_count));
        }
        rows.truncate(k);
        let items: Vec<Option<&JavaItem>> = rows.iter().map(|(item, _)| *item).collect();
        let counts = Int64Array::from(rows.iter().map(|(_, c)| *c).collect::<Vec<_>>());
        let fields = result_fields(data_type);
        let entries = StructArray::try_new(
            fields.clone(),
            vec![items_to_array(&items, data_type)?, Arc::new(counts)],
            None,
        )?;
        let list = ListArray::try_new(
            Arc::new(Field::new("item", DataType::Struct(fields), false)),
            OffsetBuffer::from_lengths([entries.len()]),
            Arc::new(entries),
            None,
        )?;
        Ok(ScalarValue::List(Arc::new(list)))
    }
}

fn result_fields(data_type: &DataType) -> Fields {
    Fields::from(vec![
        Field::new("item", data_type.clone(), true),
        Field::new("count", DataType::Int64, false),
    ])
}

fn result_type(data_type: &DataType) -> DataType {
    DataType::List(Arc::new(Field::new(
        "item",
        DataType::Struct(result_fields(data_type)),
        false,
    )))
}

fn state_fields(data_type: &DataType) -> Fields {
    Fields::from(vec![
        Field::new("sketch", DataType::Binary, false),
        Field::new("maxItemsTracked", DataType::Int32, false),
        Field::new("itemDataType", data_type.clone(), true),
        Field::new("itemDataTypeDDL", DataType::Utf8, false),
    ])
}

fn state_value(
    buffer: &TopKBuffer,
    max_items_tracked: i64,
    data_type: &DataType,
) -> Result<ScalarValue> {
    let serde = item_serde(data_type)?;
    let columns: Vec<ArrayRef> = vec![
        Arc::new(BinaryArray::from(vec![buffer.to_bytes(serde)?.as_slice()])),
        Arc::new(Int32Array::from(vec![max_items_tracked as i32])),
        new_null_array(data_type, 1),
        Arc::new(StringArray::from(vec![item_ddl(data_type)?])),
    ];
    Ok(ScalarValue::Struct(Arc::new(StructArray::try_new(
        state_fields(data_type),
        columns,
        None,
    )?)))
}

/// The item type of a state struct: the struct of `approx_top_k_accumulate`, with a binary
/// sketch, an integer size, a NULL of the item type and a string DDL, in that order.
fn state_item_type(state: &DataType, function: &str) -> Result<DataType> {
    if let DataType::Struct(fields) = state
        && let [sketch, size, item, ddl] = fields.iter().as_slice()
        && matches!(
            sketch.data_type(),
            DataType::Binary | DataType::LargeBinary | DataType::BinaryView
        )
        && size.data_type().is_integer()
        && matches!(
            ddl.data_type(),
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
        )
    {
        return Ok(item.data_type().clone());
    }
    plan_err!(
        "{function}: the state must be the struct of approx_top_k_accumulate (sketch BINARY, maxItemsTracked INT, itemDataType, itemDataTypeDDL STRING), not {state}"
    )
}

/// A column of states, read one row at a time so that only one sketch of it is in memory.
struct StateColumn {
    states: StructArray,
    sketches: BinaryArray,
    sizes: Int64Array,
    serde: ItemSerde,
    function: &'static str,
}

impl StateColumn {
    fn try_new(states: &ArrayRef, data_type: &DataType, function: &'static str) -> Result<Self> {
        let serde = item_serde(data_type)?;
        let wrong_shape = || {
            exec_datafusion_err!(
                "{function}: the state must be the struct of approx_top_k_accumulate, not {}",
                states.data_type()
            )
        };
        let states = states.as_struct_opt().ok_or_else(wrong_shape)?;
        let (Some(sketches), Some(sizes)) = (states.columns().first(), states.columns().get(1))
        else {
            return Err(wrong_shape());
        };
        let sketches = cast(sketches, &DataType::Binary)?
            .as_binary_opt::<i32>()
            .ok_or_else(wrong_shape)?
            .clone();
        let sizes = cast(sizes, &DataType::Int64)?
            .as_primitive_opt::<Int64Type>()
            .ok_or_else(wrong_shape)?
            .clone();
        Ok(Self {
            states: states.clone(),
            sketches,
            sizes,
            serde,
            function,
        })
    }

    fn len(&self) -> usize {
        self.states.len()
    }

    /// The buffer and size of row `i`, or `None` for a NULL state or sketch.
    fn get(&self, i: usize) -> Result<Option<(TopKBuffer, i64)>> {
        if self.states.is_null(i) || self.sketches.is_null(i) {
            return Ok(None);
        }
        let buffer =
            TopKBuffer::from_bytes(self.sketches.value(i), self.serde).map_err(|error| {
                match error {
                    DataFusionError::Execution(reason) => exec_datafusion_err!(
                        "Invalid call to `{}`; only valid states such as those produced by `approx_top_k_accumulate` are supported as inputs, but {reason}.",
                        self.function
                    ),
                    other => other,
                }
            })?;
        Ok(Some((buffer, self.sizes.value(i))))
    }
}

macro_rules! binary_state_accumulator {
    () => {
        fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
            Ok(vec![
                Arc::new(Field::new(
                    format!("{}[sketch]", args.name),
                    DataType::Binary,
                    true,
                )),
                Arc::new(Field::new(
                    format!("{}[maxItemsTracked]", args.name),
                    DataType::Int64,
                    true,
                )),
            ])
        }
    };
}

#[derive(Debug)]
struct TopKAccumulator {
    buffer: TopKBuffer,
    max_items_tracked: i64,
    data_type: DataType,
    /// What the accumulator gives: the top `k` items, or the state.
    output: Output,
}

#[derive(Debug, Clone, Copy)]
enum Output {
    Top(i64),
    State,
}

impl Accumulator for TopKAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        self.buffer.update(&values[0])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let serde = item_serde(&self.data_type)?;
        for sketch in states[0].as_binary::<i32>().iter().flatten() {
            self.buffer.merge(&TopKBuffer::from_bytes(sketch, serde)?);
        }
        Ok(())
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let serde = item_serde(&self.data_type)?;
        Ok(vec![
            ScalarValue::Binary(Some(self.buffer.to_bytes(serde)?)),
            ScalarValue::Int64(Some(self.max_items_tracked)),
        ])
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        match self.output {
            Output::Top(k) => self.buffer.top(k, &self.data_type),
            Output::State => state_value(&self.buffer, self.max_items_tracked, &self.data_type),
        }
    }

    fn size(&self) -> usize {
        size_of_val(self) + self.buffer.sketch.max_map_size() * 48
    }
}

/// `approx_top_k(expr[, k[, maxItemsTracked]])`.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkApproxTopK {
    signature: Signature,
}

impl Default for SparkApproxTopK {
    fn default() -> Self {
        Self::new()
    }
}

impl SparkApproxTopK {
    pub fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

fn coerce_value_and_integers(
    function: &str,
    types: &[DataType],
    max: usize,
) -> Result<Vec<DataType>> {
    let Some((value, rest)) = types.split_first() else {
        return plan_err!("{function} takes 1 to {max} arguments");
    };
    if rest.len() >= max {
        return plan_err!("{function} takes 1 to {max} arguments");
    }
    item_serde(value)?;
    let mut coerced = vec![value.clone()];
    for t in rest {
        if !t.is_integer() && *t != DataType::Null {
            return plan_err!("{function}: its integer arguments cannot be {t}");
        }
        coerced.push(DataType::Int64);
    }
    Ok(coerced)
}

impl AggregateUDFImpl for SparkApproxTopK {
    fn name(&self) -> &str {
        "approx_top_k"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        Ok(result_type(&arg_types[0]))
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        coerce_value_and_integers(self.name(), arg_types, 3)
    }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let k = integer_argument(args.exprs.get(1), self.name(), "k", DEFAULT_K)?;
        let max_items_tracked = integer_argument(
            args.exprs.get(2),
            self.name(),
            "maxItemsTracked",
            DEFAULT_MAX_ITEMS_TRACKED,
        )?;
        check_k(self.name(), k)?;
        check_max_items_tracked(self.name(), max_items_tracked)?;
        if max_items_tracked < k {
            return exec_err!(
                "[APPROX_TOP_K_MAX_ITEMS_TRACKED_LESS_THAN_K] The max items tracked `maxItemsTracked`({max_items_tracked}) of `approx_top_k` should be greater than or equal to `k`({k})."
            );
        }
        Ok(Box::new(TopKAccumulator {
            buffer: TopKBuffer::new(max_items_tracked)?,
            max_items_tracked,
            data_type: args.exprs[0].data_type(args.schema)?,
            output: Output::Top(k),
        }))
    }

    binary_state_accumulator!();
}

/// `approx_top_k_accumulate(expr[, maxItemsTracked])`.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkApproxTopKAccumulate {
    signature: Signature,
}

impl Default for SparkApproxTopKAccumulate {
    fn default() -> Self {
        Self::new()
    }
}

impl SparkApproxTopKAccumulate {
    pub fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl AggregateUDFImpl for SparkApproxTopKAccumulate {
    fn name(&self) -> &str {
        "approx_top_k_accumulate"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Struct(state_fields(&arg_types[0])))
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        coerce_value_and_integers(self.name(), arg_types, 2)
    }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let max_items_tracked = integer_argument(
            args.exprs.get(1),
            self.name(),
            "maxItemsTracked",
            DEFAULT_MAX_ITEMS_TRACKED,
        )?;
        check_max_items_tracked(self.name(), max_items_tracked)?;
        Ok(Box::new(TopKAccumulator {
            buffer: TopKBuffer::new(max_items_tracked)?,
            max_items_tracked,
            data_type: args.exprs[0].data_type(args.schema)?,
            output: Output::State,
        }))
    }

    binary_state_accumulator!();
}

/// `approx_top_k_combine(state[, maxItemsTracked])`.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkApproxTopKCombine {
    signature: Signature,
}

impl Default for SparkApproxTopKCombine {
    fn default() -> Self {
        Self::new()
    }
}

impl SparkApproxTopKCombine {
    pub fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl AggregateUDFImpl for SparkApproxTopKCombine {
    fn name(&self) -> &str {
        "approx_top_k_combine"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Struct(state_fields(&state_item_type(
            &arg_types[0],
            self.name(),
        )?)))
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let Some((state, rest)) = arg_types.split_first() else {
            return plan_err!("approx_top_k_combine takes 1 or 2 arguments");
        };
        item_serde(&state_item_type(state, self.name())?)?;
        if rest.len() > 1 || rest.iter().any(|t| !t.is_integer() && *t != DataType::Null) {
            return plan_err!("approx_top_k_combine takes a state and an integer size");
        }
        Ok(std::iter::once(state.clone())
            .chain(rest.iter().map(|_| DataType::Int64))
            .collect())
    }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let max_items_tracked = integer_argument(
            args.exprs.get(1),
            self.name(),
            "maxItemsTracked",
            KEEP_MAX_ITEMS_TRACKED,
        )?;
        if max_items_tracked != KEEP_MAX_ITEMS_TRACKED {
            check_max_items_tracked(self.name(), max_items_tracked)?;
        }
        let data_type = state_item_type(&args.exprs[0].data_type(args.schema)?, self.name())?;
        Ok(Box::new(CombineAccumulator {
            buffer: None,
            max_items_tracked,
            fixed: max_items_tracked != KEEP_MAX_ITEMS_TRACKED,
            data_type,
        }))
    }

    binary_state_accumulator!();
}

#[derive(Debug)]
struct CombineAccumulator {
    buffer: Option<TopKBuffer>,
    /// The size of the combined sketch, or of the states while it is not yet known.
    max_items_tracked: i64,
    /// Whether the size was given, so that states of any size combine into it.
    fixed: bool,
    data_type: DataType,
}

impl CombineAccumulator {
    fn add(&mut self, buffer: TopKBuffer, size: i64) -> Result<()> {
        if !self.fixed {
            if self.max_items_tracked == KEEP_MAX_ITEMS_TRACKED {
                self.max_items_tracked = size;
            } else if self.max_items_tracked != size {
                return exec_err!(
                    "[APPROX_TOP_K_SKETCH_SIZE_NOT_MATCH] Combining approx_top_k sketches of different sizes is not allowed. Found sketches of size {} and {size}.",
                    self.max_items_tracked
                );
            }
        }
        match &mut self.buffer {
            Some(combined) => combined.merge(&buffer),
            None if self.fixed => {
                let mut combined = TopKBuffer::new(self.max_items_tracked)?;
                combined.merge(&buffer);
                self.buffer = Some(combined);
            }
            None => self.buffer = Some(buffer),
        }
        Ok(())
    }
}

impl Accumulator for CombineAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let states = StateColumn::try_new(&values[0], &self.data_type, "approx_top_k_combine")?;
        for i in 0..states.len() {
            if let Some((buffer, size)) = states.get(i)? {
                self.add(buffer, size)?;
            }
        }
        Ok(())
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let serde = item_serde(&self.data_type)?;
        let sizes = states[1].as_primitive::<Int64Type>();
        for (i, sketch) in states[0].as_binary::<i32>().iter().enumerate() {
            if let Some(sketch) = sketch
                && sizes.is_valid(i)
                && sizes.value(i) != KEEP_MAX_ITEMS_TRACKED
            {
                self.add(TopKBuffer::from_bytes(sketch, serde)?, sizes.value(i))?;
            }
        }
        Ok(())
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let serde = item_serde(&self.data_type)?;
        Ok(match &self.buffer {
            Some(buffer) => vec![
                ScalarValue::Binary(Some(buffer.to_bytes(serde)?)),
                ScalarValue::Int64(Some(self.max_items_tracked)),
            ],
            None => vec![ScalarValue::Binary(None), ScalarValue::Int64(None)],
        })
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        let size = if self.max_items_tracked == KEEP_MAX_ITEMS_TRACKED {
            DEFAULT_MAX_ITEMS_TRACKED
        } else {
            self.max_items_tracked
        };
        let buffer = match self.buffer.take() {
            Some(buffer) => buffer,
            None => TopKBuffer::new(size)?,
        };
        let state = state_value(&buffer, size, &self.data_type);
        self.buffer = Some(buffer);
        state
    }

    fn size(&self) -> usize {
        size_of_val(self)
            + self
                .buffer
                .as_ref()
                .map_or(0, |b| b.sketch.max_map_size() * 48)
    }
}

/// `approx_top_k_estimate(state[, k])`.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkApproxTopKEstimate {
    signature: Signature,
}

impl Default for SparkApproxTopKEstimate {
    fn default() -> Self {
        Self::new()
    }
}

impl SparkApproxTopKEstimate {
    pub fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for SparkApproxTopKEstimate {
    fn name(&self) -> &str {
        "approx_top_k_estimate"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        Ok(result_type(&state_item_type(&arg_types[0], self.name())?))
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let Some((state, rest)) = arg_types.split_first() else {
            return plan_err!("approx_top_k_estimate takes 1 or 2 arguments");
        };
        item_serde(&state_item_type(state, self.name())?)?;
        if rest.len() > 1 || rest.iter().any(|t| !t.is_integer() && *t != DataType::Null) {
            return plan_err!("approx_top_k_estimate takes a state and an integer k");
        }
        Ok(std::iter::once(state.clone())
            .chain(rest.iter().map(|_| DataType::Int64))
            .collect())
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let rows = args.number_rows;
        let data_type = state_item_type(&args.args[0].data_type(), self.name())?;
        let states = args.args[0].to_array(rows)?;
        let ks = match args.args.get(1) {
            Some(k) => cast(&k.to_array(rows)?, &DataType::Int64)?,
            None => Arc::new(Int64Array::from(vec![DEFAULT_K; rows])),
        };
        let ks = ks.as_primitive::<Int64Type>();
        let states = StateColumn::try_new(&states, &data_type, "approx_top_k_estimate")?;
        let values = (0..states.len())
            .map(|i| {
                let Some((buffer, _)) = states.get(i)? else {
                    return ScalarValue::try_from(&result_type(&data_type));
                };
                if ks.is_null(i) {
                    return exec_err!(
                        "[APPROX_TOP_K_NULL_ARG] The value of `k` in `approx_top_k_estimate` cannot be NULL."
                    );
                }
                check_k(self.name(), ks.value(i))?;
                buffer.top(ks.value(i), &data_type)
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(ColumnarValue::Array(ScalarValue::iter_to_array(values)?))
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{BinaryViewArray, LargeBinaryArray};

    use super::*;

    fn buffer_of(values: ArrayRef) -> Result<TopKBuffer> {
        let mut buffer = TopKBuffer::new(DEFAULT_MAX_ITEMS_TRACKED)?;
        buffer.update(&values)?;
        Ok(buffer)
    }

    fn top_strings(buffer: &TopKBuffer, k: i64) -> Result<Vec<(Option<String>, i64)>> {
        let ScalarValue::List(list) = buffer.top(k, &DataType::Utf8)? else {
            return exec_err!("not a list");
        };
        let entries = list.value(0);
        let entries = entries.as_struct();
        let items = entries.column(0).as_string::<i32>();
        let counts = entries.column(1).as_primitive::<Int64Type>();
        Ok((0..entries.len())
            .map(|i| {
                (
                    items.is_valid(i).then(|| items.value(i).to_string()),
                    counts.value(i),
                )
            })
            .collect())
    }

    #[test]
    fn nulls_follow_items_counted_as_often() -> Result<()> {
        // Spark: ('b', 2), (NULL, 2), ('c', 1).
        let values: ArrayRef = Arc::new(StringArray::from(vec![
            Some("b"),
            Some("b"),
            None,
            None,
            Some("c"),
        ]));
        let top = top_strings(&buffer_of(values)?, 3)?;
        assert_eq!(
            top,
            vec![
                (Some("b".to_string()), 2),
                (None, 2),
                (Some("c".to_string()), 1)
            ]
        );
        Ok(())
    }

    #[test]
    fn state_bytes_are_sparks() -> Result<()> {
        // `approx_top_k_accumulate` of 0, 0, 1 in Spark 4.1.4.
        let values: ArrayRef = Arc::new(Int32Array::from(vec![0, 0, 1]));
        let bytes = buffer_of(values)?.to_bytes(ItemSerde::Numbers)?;
        let hex: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
        assert_eq!(
            hex,
            "04010a0e0300000002000000000000000300000000000000000000000000000002000000000000000100000000000000090000000009010000000000000000000000"
        );
        let back = TopKBuffer::from_bytes(&bytes, ItemSerde::Numbers)?;
        assert_eq!(back.null_count, 0);
        assert_eq!(back.sketch.estimate(&JavaItem::Int(0)), 2);
        Ok(())
    }

    /// A column of states of INT items with the given sketches.
    fn state_of(sketches: ArrayRef) -> Result<ArrayRef> {
        let rows = sketches.len();
        let fields = Fields::from(vec![
            Field::new("sketch", sketches.data_type().clone(), false),
            Field::new("maxItemsTracked", DataType::Int32, false),
            Field::new("itemDataType", DataType::Int32, true),
            Field::new("itemDataTypeDDL", DataType::Utf8, false),
        ]);
        let columns: Vec<ArrayRef> = vec![
            sketches,
            Arc::new(Int32Array::from(vec![10_000; rows])),
            new_null_array(&DataType::Int32, rows),
            Arc::new(StringArray::from(vec!["item INT NOT NULL"; rows])),
        ];
        Ok(Arc::new(StructArray::try_new(fields, columns, None)?))
    }

    #[test]
    fn states_of_any_binary_type_are_read() -> Result<()> {
        let values: ArrayRef = Arc::new(Int32Array::from(vec![0, 0, 1]));
        let bytes = buffer_of(values)?.to_bytes(ItemSerde::Numbers)?;
        let sketches: [ArrayRef; 3] = [
            Arc::new(BinaryArray::from_iter_values([bytes.as_slice()])),
            Arc::new(LargeBinaryArray::from_iter_values([bytes.as_slice()])),
            Arc::new(BinaryViewArray::from_iter_values([bytes.as_slice()])),
        ];
        for sketches in sketches {
            let state = state_of(sketches)?;
            let state_type = state.data_type().clone();
            SparkApproxTopKEstimate::new().coerce_types(std::slice::from_ref(&state_type))?;
            SparkApproxTopKCombine::new().coerce_types(&[state_type])?;
            let states = StateColumn::try_new(&state, &DataType::Int32, "approx_top_k_estimate")?;
            let Some((buffer, size)) = states.get(0)? else {
                return exec_err!("the state was read as NULL");
            };
            assert_eq!(buffer.sketch.estimate(&JavaItem::Int(0)), 2);
            assert_eq!(buffer.sketch.estimate(&JavaItem::Int(1)), 1);
            assert_eq!(size, 10_000);
        }
        Ok(())
    }

    #[test]
    fn states_of_another_shape_are_errors() -> Result<()> {
        let field = |name: &str, data_type: DataType| Field::new(name, data_type, true);
        let wrong = [
            DataType::Int64,
            DataType::Struct(Fields::from(vec![field("itemDataType", DataType::Int32)])),
            DataType::Struct(Fields::from(vec![
                field("sketch", DataType::Int32),
                field("maxItemsTracked", DataType::Int32),
                field("itemDataType", DataType::Int32),
                field("itemDataTypeDDL", DataType::Utf8),
            ])),
            DataType::Struct(Fields::from(vec![
                field("sketch", DataType::Binary),
                field("maxItemsTracked", DataType::Utf8),
                field("itemDataType", DataType::Int32),
                field("itemDataTypeDDL", DataType::Utf8),
            ])),
        ];
        for state in wrong {
            let estimate =
                SparkApproxTopKEstimate::new().coerce_types(std::slice::from_ref(&state));
            assert!(estimate.is_err(), "{state}");
            let combine = SparkApproxTopKCombine::new().coerce_types(std::slice::from_ref(&state));
            assert!(combine.is_err(), "{state}");
        }
        // At execution, a column of another shape is an error, not a panic.
        let read = |states: &ArrayRef| {
            StateColumn::try_new(states, &DataType::Int32, "approx_top_k_estimate")
                .and_then(|states| states.get(0))
                .is_err()
        };
        assert!(read(&(Arc::new(Int32Array::from(vec![1])) as ArrayRef)));
        assert!(read(&state_of(Arc::new(Int32Array::from(vec![1])))?));
        Ok(())
    }

    #[test]
    fn forged_states_are_errors() -> Result<()> {
        // 32 bytes that claim a map of 2^40 slots.
        let mut forged = vec![4, 1, 10, 14, 40, 0, 0, 0];
        forged.extend_from_slice(&1_u64.to_le_bytes());
        forged.extend_from_slice(&1_i64.to_le_bytes());
        forged.extend_from_slice(&0_i64.to_le_bytes());
        let state = state_of(Arc::new(BinaryArray::from_iter_values([forged.as_slice()])))?;
        let states = StateColumn::try_new(&state, &DataType::Int32, "approx_top_k_estimate")?;
        let Err(error) = states.get(0) else {
            return exec_err!("a forged state was read");
        };
        assert!(
            error
                .to_string()
                .contains("Invalid call to `approx_top_k_estimate`; only valid states"),
            "{error}"
        );
        Ok(())
    }

    #[test]
    fn map_sizes_are_sparks() {
        assert_eq!(max_map_size(10_000), 16_384);
        assert_eq!(max_map_size(10), 16);
    }
}
