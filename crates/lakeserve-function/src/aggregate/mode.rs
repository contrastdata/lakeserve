use std::cmp::Ordering;
use std::fmt::Debug;
use std::hash::Hash;
use std::sync::Arc;

mod spark_order;

/// [Credit]: <https://github.com/datafusion-contrib/datafusion-functions-extra/blob/5fa184df2589f09e90035c5e6a0d2c88c57c298a/src/mode.rs>
use datafusion::arrow::array::{
    Array, ArrayAccessor, ArrayIter, ArrayRef, ArrowPrimitiveType, AsArray,
};
use datafusion::arrow::datatypes::{
    ArrowNativeType, DataType, Date32Type, Date64Type, Decimal128Type, DurationMicrosecondType,
    Field, FieldRef, Float16Type, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type,
    Int64Type, Time32MillisecondType, Time32SecondType, Time64MicrosecondType,
    Time64NanosecondType, TimeUnit, TimestampMicrosecondType, TimestampMillisecondType,
    TimestampNanosecondType, TimestampSecondType, UInt8Type, UInt16Type, UInt32Type, UInt64Type,
};
use datafusion::common::cast::{
    as_boolean_array, as_list_array, as_primitive_array, as_string_array,
};
use datafusion::common::{exec_err, not_impl_err};
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::utils::AggregateOrderSensitivity;
use datafusion::logical_expr::{Accumulator, AggregateUDFImpl, Signature, Volatility};
use datafusion::physical_expr::aggregate::utils::Hashable;
use datafusion::scalar::ScalarValue;
use indexmap::IndexMap;

use super::float_order;
use super::utils::get_scalar_value;

/// The `ModeFunction` calculates the mode (most frequent value) from a set of values.
///
/// - Null values are ignored during the calculation.
/// - If multiple values have the same frequency, the one Spark returns is returned: the first in
///   the order of Spark's hash map (see [`spark_order`]).
/// - If the optional second argument `deterministic` is true (Spark's `mode(col, deterministic)`),
///   the LOWEST value among the most frequent values is returned instead.
/// - Spark's `mode() WITHIN GROUP (ORDER BY col)` SQL syntax is rewritten by the plan
///   resolver into the `"lowest"` (ascending) / `"highest"` (descending) tie-break
///   sentinels as the second argument; see [`TieBreak`].
#[derive(PartialEq, Eq, Hash)]
pub struct ModeFunction {
    signature: Signature,
}

impl Debug for ModeFunction {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ModeFunction")
            .field("signature", &self.signature)
            .finish()
    }
}

impl Default for ModeFunction {
    fn default() -> Self {
        Self::new()
    }
}

impl ModeFunction {
    pub fn new() -> Self {
        Self {
            signature: Signature::variadic_any(Volatility::Immutable),
        }
    }
}

impl AggregateUDFImpl for ModeFunction {
    fn name(&self) -> &str {
        "mode"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn order_sensitivity(&self) -> AggregateOrderSensitivity {
        // Of the values that are as frequent as each other, the least or the greatest is returned.
        AggregateOrderSensitivity::Insensitive
    }

    fn follows_from_rows(&self) -> bool {
        // Floats are counted by their bits, and ties are broken in a total order.
        true
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        Ok(arg_types[0].clone())
    }

    fn accumulator(&self, acc_args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let data_type = &acc_args.exprs[0].data_type(acc_args.schema)?;
        let tie_break = resolve_tie_break(&acc_args)?;

        let accumulator: Box<dyn Accumulator> = match data_type {
            DataType::Int8 => Box::new(PrimitiveModeAccumulator::<Int8Type>::new(
                data_type, tie_break,
            )),
            DataType::Int16 => Box::new(PrimitiveModeAccumulator::<Int16Type>::new(
                data_type, tie_break,
            )),
            DataType::Int32 => Box::new(PrimitiveModeAccumulator::<Int32Type>::new(
                data_type, tie_break,
            )),
            DataType::Int64 => Box::new(PrimitiveModeAccumulator::<Int64Type>::new(
                data_type, tie_break,
            )),
            DataType::UInt8 => Box::new(PrimitiveModeAccumulator::<UInt8Type>::new(
                data_type, tie_break,
            )),
            DataType::UInt16 => Box::new(PrimitiveModeAccumulator::<UInt16Type>::new(
                data_type, tie_break,
            )),
            DataType::UInt32 => Box::new(PrimitiveModeAccumulator::<UInt32Type>::new(
                data_type, tie_break,
            )),
            DataType::UInt64 => Box::new(PrimitiveModeAccumulator::<UInt64Type>::new(
                data_type, tie_break,
            )),

            DataType::Decimal128(..) => Box::new(PrimitiveModeAccumulator::<Decimal128Type>::new(
                data_type, tie_break,
            )),
            DataType::Duration(TimeUnit::Microsecond) => {
                Box::new(PrimitiveModeAccumulator::<DurationMicrosecondType>::new(
                    data_type, tie_break,
                ))
            }
            DataType::Date32 => Box::new(PrimitiveModeAccumulator::<Date32Type>::new(
                data_type, tie_break,
            )),
            DataType::Date64 => Box::new(PrimitiveModeAccumulator::<Date64Type>::new(
                data_type, tie_break,
            )),
            DataType::Time32(TimeUnit::Millisecond) => {
                Box::new(PrimitiveModeAccumulator::<Time32MillisecondType>::new(
                    data_type, tie_break,
                ))
            }
            DataType::Time32(TimeUnit::Second) => Box::new(PrimitiveModeAccumulator::<
                Time32SecondType,
            >::new(data_type, tie_break)),
            DataType::Time64(TimeUnit::Microsecond) => {
                Box::new(PrimitiveModeAccumulator::<Time64MicrosecondType>::new(
                    data_type, tie_break,
                ))
            }
            DataType::Time64(TimeUnit::Nanosecond) => {
                Box::new(PrimitiveModeAccumulator::<Time64NanosecondType>::new(
                    data_type, tie_break,
                ))
            }
            DataType::Timestamp(TimeUnit::Microsecond, _) => {
                Box::new(PrimitiveModeAccumulator::<TimestampMicrosecondType>::new(
                    data_type, tie_break,
                ))
            }
            DataType::Timestamp(TimeUnit::Millisecond, _) => {
                Box::new(PrimitiveModeAccumulator::<TimestampMillisecondType>::new(
                    data_type, tie_break,
                ))
            }
            DataType::Timestamp(TimeUnit::Nanosecond, _) => {
                Box::new(PrimitiveModeAccumulator::<TimestampNanosecondType>::new(
                    data_type, tie_break,
                ))
            }
            DataType::Timestamp(TimeUnit::Second, _) => {
                Box::new(PrimitiveModeAccumulator::<TimestampSecondType>::new(
                    data_type, tie_break,
                ))
            }

            DataType::Float16 => Box::new(FloatModeAccumulator::<Float16Type>::new(
                data_type, tie_break,
            )),
            DataType::Float32 => Box::new(FloatModeAccumulator::<Float32Type>::new(
                data_type, tie_break,
            )),
            DataType::Float64 => Box::new(FloatModeAccumulator::<Float64Type>::new(
                data_type, tie_break,
            )),

            DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8 => {
                Box::new(BytesModeAccumulator::new(data_type, tie_break))
            }
            DataType::Boolean => Box::new(BooleanModeAccumulator::new(tie_break)),
            _ => {
                return not_impl_err!("Unsupported data type: {:?} for mode function", data_type);
            }
        };

        Ok(accumulator)
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        // The accumulators emit their state as lists in `state()`, so the state fields
        // must be declared as list types for the partial aggregation output schema to
        // match. `BytesModeAccumulator` stores its state values as `Utf8` regardless of
        // the input string type, and all accumulators emit `Int64` frequencies.
        let value_type = match args.input_fields[0].data_type() {
            DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8 => DataType::Utf8,
            other => other.clone(),
        };

        Ok(vec![
            Field::new(
                "values",
                DataType::List(Arc::new(Field::new_list_field(value_type, true))),
                true,
            )
            .into(),
            Field::new(
                "frequencies",
                DataType::List(Arc::new(Field::new_list_field(DataType::Int64, true))),
                true,
            )
            .into(),
        ])
    }
}

/// How ties between equally frequent values are broken.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TieBreak {
    /// Spark requires no particular value among the most frequent values, and returns the first
    /// in the order of its hash map, as this does.
    Any,
    /// Return the lowest of the most frequent values.
    Lowest,
    /// Return the highest of the most frequent values.
    Highest,
}

/// Resolves the tie-breaking strategy from the optional second argument.
///
/// Spark passes `mode(col, deterministic)` with a boolean literal, where true means
/// the lowest value among the most frequent values is returned. The plan resolver
/// rewrites `mode() WITHIN GROUP (ORDER BY col)` to the string sentinels `"lowest"`
/// (ascending order) and `"highest"` (descending order).
fn resolve_tie_break(args: &AccumulatorArgs) -> Result<TieBreak> {
    let Some(expr) = args.exprs.get(1) else {
        return Ok(TieBreak::Any);
    };
    let value = get_scalar_value(expr).map_err(|_| {
        DataFusionError::Plan("mode requires deterministic to be a constant boolean".to_string())
    })?;
    match value {
        ScalarValue::Boolean(Some(false)) => Ok(TieBreak::Any),
        ScalarValue::Boolean(Some(true)) => Ok(TieBreak::Lowest),
        ScalarValue::Utf8(Some(value))
        | ScalarValue::LargeUtf8(Some(value))
        | ScalarValue::Utf8View(Some(value)) => match value.as_str() {
            "lowest" => Ok(TieBreak::Lowest),
            "highest" => Ok(TieBreak::Highest),
            value => exec_err!("invalid tie-break strategy for mode: {value}"),
        },
        value => exec_err!(
            "mode requires deterministic to be a non-null boolean literal, got {}",
            value.data_type()
        ),
    }
}

/// Of the values in `value_counts`, kept in the order first seen, the most frequent one that
/// Spark returns: the only one, or of several, the first in the order of Spark's hash map, which
/// `hash_code` (the value's Java `hashCode` in Spark) decides.
fn spark_mode<K: Clone>(
    value_counts: &IndexMap<K, i64>,
    hash_code: impl Fn(&K) -> i32,
) -> Option<K> {
    let max_count = *value_counts.values().max()?;
    let mut most_frequent = value_counts
        .iter()
        .filter(|(_, count)| **count == max_count);
    let first = most_frequent.next()?.0;
    if most_frequent.next().is_none() {
        return Some(first.clone());
    }
    let hash_codes = value_counts.keys().map(hash_code).collect::<Vec<_>>();
    spark_order::visit_order(&hash_codes)
        .into_iter()
        .find_map(|index| {
            let (value, count) = value_counts.get_index(index)?;
            (*count == max_count).then(|| value.clone())
        })
}

/// [Credit]: <https://github.com/datafusion-contrib/datafusion-functions-extra/blob/5fa184df2589f09e90035c5e6a0d2c88c57c298a/src/common/mode/native.rs>
#[derive(Debug)]
pub struct PrimitiveModeAccumulator<T>
where
    T: ArrowPrimitiveType + Send,
    T::Native: Eq + Hash,
{
    value_counts: IndexMap<T::Native, i64>,
    data_type: DataType,
    tie_break: TieBreak,
}

impl<T> PrimitiveModeAccumulator<T>
where
    T: ArrowPrimitiveType + Send,
    T::Native: Eq + Hash + Clone,
{
    pub fn new(data_type: &DataType, tie_break: TieBreak) -> Self {
        Self {
            value_counts: IndexMap::default(),
            data_type: data_type.clone(),
            tie_break,
        }
    }
}

impl<T> Accumulator for PrimitiveModeAccumulator<T>
where
    T: ArrowPrimitiveType + Send + Debug,
    T::Native: Eq + Hash + Clone + PartialOrd + Debug,
{
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        if values.is_empty() {
            return Ok(());
        }
        let arr = as_primitive_array::<T>(&values[0])?;

        for value in arr.iter().flatten() {
            let counter = self.value_counts.entry(value).or_insert(0);
            *counter += 1;
        }

        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        if self.tie_break == TieBreak::Any {
            let mode = spark_mode(&self.value_counts, |value| {
                let value = value.to_i64().unwrap_or_else(|| value.as_usize() as i64);
                spark_order::integer_hash_code(&self.data_type, value)
            });
            return ScalarValue::new_primitive::<T>(mode, &self.data_type);
        }
        let mut max_value: Option<T::Native> = None;
        let mut max_count: i64 = 0;

        self.value_counts.iter().for_each(|(value, &count)| {
            match count.cmp(&max_count) {
                std::cmp::Ordering::Greater => {
                    max_value = Some(*value);
                    max_count = count;
                }
                std::cmp::Ordering::Equal => {
                    max_value = match max_value {
                        Some(ref current_max_value)
                            if self.tie_break == TieBreak::Lowest && value < current_max_value =>
                        {
                            Some(*value)
                        }
                        Some(ref current_max_value)
                            if self.tie_break != TieBreak::Lowest && value > current_max_value =>
                        {
                            Some(*value)
                        }
                        Some(ref current_max_value) => Some(*current_max_value),
                        None => Some(*value),
                    };
                }
                _ => {} // Do nothing if count is less than max_count
            }
        });

        match max_value {
            Some(val) => ScalarValue::new_primitive::<T>(Some(val), &self.data_type),
            None => ScalarValue::new_primitive::<T>(None, &self.data_type),
        }
    }

    fn size(&self) -> usize {
        size_of_val(&self.value_counts) + self.value_counts.len() * size_of::<(T::Native, i64)>()
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let values: Vec<ScalarValue> = self
            .value_counts
            .keys()
            .map(|key| ScalarValue::new_primitive::<T>(Some(*key), &self.data_type))
            .collect::<Result<Vec<_>>>()?;

        let frequencies: Vec<ScalarValue> = self
            .value_counts
            .values()
            .map(|count| ScalarValue::from(*count))
            .collect();

        let values_scalar = ScalarValue::new_list_nullable(&values, &self.data_type.clone());
        let frequencies_scalar = ScalarValue::new_list_nullable(&frequencies, &DataType::Int64);

        Ok(vec![
            ScalarValue::List(values_scalar),
            ScalarValue::List(frequencies_scalar),
        ])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        if states.is_empty() {
            return Ok(());
        }

        let values_list = as_list_array(&states[0])?;
        let counts_list = as_list_array(&states[1])?;

        for i in 0..values_list.len() {
            if values_list.is_null(i) || counts_list.is_null(i) {
                continue;
            }
            let values = values_list.value(i);
            let counts = counts_list.value(i);
            let values_array = as_primitive_array::<T>(&values)?;
            let counts_array = as_primitive_array::<Int64Type>(&counts)?;

            for j in 0..values_array.len() {
                let value = values_array.value(j);
                let count = counts_array.value(j);
                let entry = self.value_counts.entry(value).or_insert(0);
                *entry += count;
            }
        }

        Ok(())
    }
}

#[derive(Debug)]
pub struct FloatModeAccumulator<T>
where
    T: ArrowPrimitiveType,
{
    value_counts: IndexMap<Hashable<T::Native>, i64>,
    data_type: DataType,
    tie_break: TieBreak,
}

impl<T> FloatModeAccumulator<T>
where
    T: ArrowPrimitiveType,
{
    pub fn new(data_type: &DataType, tie_break: TieBreak) -> Self {
        Self {
            value_counts: IndexMap::default(),
            data_type: data_type.clone(),
            tie_break,
        }
    }
}

impl<T> Accumulator for FloatModeAccumulator<T>
where
    T: ArrowPrimitiveType + Send + Debug,
    T::Native: PartialOrd + Debug + Clone,
{
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        if values.is_empty() {
            return Ok(());
        }

        let arr = as_primitive_array::<T>(&values[0])?;

        for value in arr.iter().flatten() {
            let counter = self.value_counts.entry(Hashable(value)).or_insert(0);
            *counter += 1;
        }

        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        if self.tie_break == TieBreak::Any {
            let mode = spark_mode(
                &self.value_counts,
                |value| match ScalarValue::new_primitive::<T>(Some(value.0), &self.data_type) {
                    Ok(ScalarValue::Float64(Some(value))) => spark_order::double_hash_code(value),
                    Ok(ScalarValue::Float32(Some(value))) => spark_order::float_hash_code(value),
                    Ok(ScalarValue::Float16(Some(value))) => {
                        spark_order::float_hash_code(value.to_f32())
                    }
                    _ => 0,
                },
            );
            return ScalarValue::new_primitive::<T>(mode.map(|value| value.0), &self.data_type);
        }
        let mut max_value: Option<T::Native> = None;
        let mut max_count: i64 = 0;

        self.value_counts.iter().for_each(|(value, &count)| {
            match count.cmp(&max_count) {
                std::cmp::Ordering::Greater => {
                    max_value = Some(value.0);
                    max_count = count;
                }
                std::cmp::Ordering::Equal => {
                    max_value = match max_value {
                        // Floats are compared in a total order, so that
                        // of zero and negative zero, or of NaNs, the same one is taken
                        // whatever order the counts are visited in.
                        Some(current_max_value)
                            if self.tie_break == TieBreak::Lowest
                                && float_order(value.0, current_max_value) == Ordering::Less =>
                        {
                            Some(value.0)
                        }
                        Some(current_max_value)
                            if self.tie_break != TieBreak::Lowest
                                && float_order(value.0, current_max_value) == Ordering::Greater =>
                        {
                            Some(value.0)
                        }
                        Some(current_max_value) => Some(current_max_value),
                        None => Some(value.0),
                    };
                }
                _ => {} // Do nothing if count is less than max_count
            }
        });

        match max_value {
            Some(val) => ScalarValue::new_primitive::<T>(Some(val), &self.data_type),
            None => ScalarValue::new_primitive::<T>(None, &self.data_type),
        }
    }

    fn size(&self) -> usize {
        size_of_val(&self.value_counts)
            + self.value_counts.len() * size_of::<(Hashable<T::Native>, i64)>()
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let values: Vec<ScalarValue> = self
            .value_counts
            .keys()
            .map(|key| ScalarValue::new_primitive::<T>(Some(key.0), &self.data_type))
            .collect::<Result<Vec<_>>>()?;

        let frequencies: Vec<ScalarValue> = self
            .value_counts
            .values()
            .map(|count| ScalarValue::from(*count))
            .collect();

        let values_scalar = ScalarValue::new_list_nullable(&values, &self.data_type.clone());
        let frequencies_scalar = ScalarValue::new_list_nullable(&frequencies, &DataType::Int64);

        Ok(vec![
            ScalarValue::List(values_scalar),
            ScalarValue::List(frequencies_scalar),
        ])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        if states.is_empty() {
            return Ok(());
        }

        let values_list = as_list_array(&states[0])?;
        let counts_list = as_list_array(&states[1])?;

        for i in 0..values_list.len() {
            if values_list.is_null(i) || counts_list.is_null(i) {
                continue;
            }
            let values = values_list.value(i);
            let counts = counts_list.value(i);
            let values_array = as_primitive_array::<T>(&values)?;
            let counts_array = as_primitive_array::<Int64Type>(&counts)?;

            for j in 0..values_array.len() {
                let count = counts_array.value(j);
                let entry = self
                    .value_counts
                    .entry(Hashable(values_array.value(j)))
                    .or_insert(0);
                *entry += count;
            }
        }

        Ok(())
    }
}

#[derive(Debug)]
struct BooleanModeAccumulator {
    value_counts: IndexMap<bool, i64>,
    tie_break: TieBreak,
}

impl BooleanModeAccumulator {
    fn new(tie_break: TieBreak) -> Self {
        Self {
            value_counts: IndexMap::new(),
            tie_break,
        }
    }

    fn add(&mut self, value: bool, count: usize) {
        if count > 0 {
            *self.value_counts.entry(value).or_insert(0) += count as i64;
        }
    }
}

impl Accumulator for BooleanModeAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let array = as_boolean_array(&values[0])?;
        // The values are kept in the order first seen.
        if let Some(first) = array.iter().flatten().next() {
            for value in [first, !first] {
                let count = if value {
                    array.true_count()
                } else {
                    array.false_count()
                };
                self.add(value, count);
            }
        }
        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        let mode = match self.tie_break {
            // `Boolean.hashCode`.
            TieBreak::Any => {
                spark_mode(&self.value_counts, |value| if *value { 1231 } else { 1237 })
            }
            TieBreak::Lowest | TieBreak::Highest => {
                let last = self.tie_break == TieBreak::Highest;
                (self.value_counts.iter())
                    .max_by_key(|(value, count)| (**count, **value == last))
                    .map(|(value, _)| *value)
            }
        };
        Ok(ScalarValue::Boolean(mode))
    }

    fn size(&self) -> usize {
        size_of_val(self) + self.value_counts.capacity() * size_of::<(bool, i64)>()
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let (values, counts): (Vec<_>, Vec<_>) = (self.value_counts.iter())
            .map(|(value, count)| (ScalarValue::from(*value), ScalarValue::from(*count)))
            .unzip();
        Ok(vec![
            ScalarValue::List(ScalarValue::new_list_nullable(&values, &DataType::Boolean)),
            ScalarValue::List(ScalarValue::new_list_nullable(&counts, &DataType::Int64)),
        ])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let (values, counts) = (as_list_array(&states[0])?, as_list_array(&states[1])?);
        for (values, counts) in values.iter().zip(counts.iter()) {
            let (Some(values), Some(counts)) = (values, counts) else {
                continue;
            };
            let counts = as_primitive_array::<Int64Type>(&counts)?;
            for (value, count) in as_boolean_array(&values)?.iter().zip(counts) {
                if let (Some(value), Some(count)) = (value, count) {
                    self.add(value, count as usize);
                }
            }
        }
        Ok(())
    }
}

/// [Credit]: <https://github.com/datafusion-contrib/datafusion-functions-extra/blob/5fa184df2589f09e90035c5e6a0d2c88c57c298a/src/common/mode/bytes.rs>
#[derive(Debug)]
pub struct BytesModeAccumulator {
    value_counts: IndexMap<String, i64>,
    data_type: DataType,
    tie_break: TieBreak,
}

impl BytesModeAccumulator {
    pub fn new(data_type: &DataType, tie_break: TieBreak) -> Self {
        Self {
            value_counts: IndexMap::new(),
            data_type: data_type.clone(),
            tie_break,
        }
    }

    fn update_counts<'a, V>(&mut self, array: V)
    where
        V: ArrayAccessor<Item = &'a str>,
    {
        for value in ArrayIter::new(array).flatten() {
            let key = value;
            if let Some(count) = self.value_counts.get_mut(key) {
                *count += 1;
            } else {
                self.value_counts.insert(key.to_string(), 1);
            }
        }
    }
}

impl Accumulator for BytesModeAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        if values.is_empty() {
            return Ok(());
        }

        match &self.data_type {
            DataType::Utf8View => {
                let array = values[0].as_string_view();
                self.update_counts(array);
            }
            _ => {
                let array = values[0].as_string::<i32>();
                self.update_counts(array);
            }
        };

        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        if self.value_counts.is_empty() {
            return match &self.data_type {
                DataType::Utf8View => Ok(ScalarValue::Utf8View(None)),
                _ => Ok(ScalarValue::Utf8(None)),
            };
        }

        let mode = match self.tie_break {
            TieBreak::Any => spark_mode(&self.value_counts, |value| {
                spark_order::string_hash_code(value)
            }),
            TieBreak::Lowest | TieBreak::Highest => self
                .value_counts
                .iter()
                .max_by(|a, b| {
                    a.1.cmp(b.1).then_with(|| match self.tie_break {
                        TieBreak::Highest => a.0.cmp(b.0),
                        // Reversed, so that the lowest of equal counts is the maximum.
                        TieBreak::Any | TieBreak::Lowest => b.0.cmp(a.0),
                    })
                })
                .map(|(value, _)| value.clone()),
        };

        match mode {
            Some(result) => match &self.data_type {
                DataType::Utf8View => Ok(ScalarValue::Utf8View(Some(result))),
                _ => Ok(ScalarValue::Utf8(Some(result))),
            },
            None => match &self.data_type {
                DataType::Utf8View => Ok(ScalarValue::Utf8View(None)),
                _ => Ok(ScalarValue::Utf8(None)),
            },
        }
    }

    fn size(&self) -> usize {
        self.value_counts.capacity() * size_of::<(String, i64)>() + size_of_val(&self.data_type)
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let values: Vec<ScalarValue> = self
            .value_counts
            .keys()
            .map(|key| ScalarValue::Utf8(Some(key.to_string())))
            .collect();

        let frequencies: Vec<ScalarValue> = self
            .value_counts
            .values()
            .map(|&count| ScalarValue::Int64(Some(count)))
            .collect();

        let values_scalar = ScalarValue::new_list_nullable(&values, &DataType::Utf8);
        let frequencies_scalar = ScalarValue::new_list_nullable(&frequencies, &DataType::Int64);

        Ok(vec![
            ScalarValue::List(values_scalar),
            ScalarValue::List(frequencies_scalar),
        ])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        if states.is_empty() {
            return Ok(());
        }

        let values_list = as_list_array(&states[0])?;
        let counts_list = as_list_array(&states[1])?;

        for i in 0..values_list.len() {
            if values_list.is_null(i) || counts_list.is_null(i) {
                continue;
            }
            let values = values_list.value(i);
            let counts = counts_list.value(i);
            let values_array = as_string_array(&values)?;
            let counts_array = as_primitive_array::<Int64Type>(&counts)?;

            for (j, value_option) in values_array.iter().enumerate() {
                if let Some(value) = value_option {
                    let count = counts_array.value(j);
                    let entry = self.value_counts.entry(value.to_string()).or_insert(0);
                    *entry += count;
                }
            }
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{ArrayRef, GenericByteViewArray, StringArray};

    use super::*;

    #[test]
    fn test_mode_accumulator_single_mode_utf8() -> Result<()> {
        let mut acc = BytesModeAccumulator::new(&DataType::Utf8, TieBreak::Any);
        let values: ArrayRef = Arc::new(StringArray::from(vec![
            Some("apple"),
            Some("banana"),
            Some("apple"),
            Some("orange"),
            Some("banana"),
            Some("apple"),
        ]));

        acc.update_batch(&[values])?;
        let result = acc.evaluate()?;

        assert_eq!(result, ScalarValue::Utf8(Some("apple".to_string())));
        Ok(())
    }

    #[test]
    fn test_mode_accumulator_tie_utf8() -> Result<()> {
        let mut acc = BytesModeAccumulator::new(&DataType::Utf8, TieBreak::Any);
        let values: ArrayRef = Arc::new(StringArray::from(vec![
            Some("apple"),
            Some("banana"),
            Some("apple"),
            Some("orange"),
            Some("banana"),
        ]));

        acc.update_batch(&[values])?;
        let result = acc.evaluate()?;

        assert_eq!(result, ScalarValue::Utf8(Some("banana".to_string())));
        Ok(())
    }

    #[test]
    fn test_mode_accumulator_all_nulls_utf8() -> Result<()> {
        let mut acc = BytesModeAccumulator::new(&DataType::Utf8, TieBreak::Any);
        let values: ArrayRef = Arc::new(StringArray::from(vec![None as Option<&str>, None, None]));

        acc.update_batch(&[values])?;
        let result = acc.evaluate()?;

        assert_eq!(result, ScalarValue::Utf8(None));
        Ok(())
    }

    #[test]
    fn test_mode_accumulator_with_nulls_utf8() -> Result<()> {
        let mut acc = BytesModeAccumulator::new(&DataType::Utf8, TieBreak::Any);
        let values: ArrayRef = Arc::new(StringArray::from(vec![
            Some("apple"),
            None,
            Some("banana"),
            Some("apple"),
            None,
            None,
            None,
            Some("banana"),
        ]));

        acc.update_batch(&[values])?;
        let result = acc.evaluate()?;

        assert_eq!(result, ScalarValue::Utf8(Some("banana".to_string())));
        Ok(())
    }

    #[test]
    fn test_mode_accumulator_single_mode_utf8view() -> Result<()> {
        let mut acc = BytesModeAccumulator::new(&DataType::Utf8View, TieBreak::Any);
        let values: ArrayRef = Arc::new(GenericByteViewArray::from(vec![
            Some("apple"),
            Some("banana"),
            Some("apple"),
            Some("orange"),
            Some("banana"),
            Some("apple"),
        ]));

        acc.update_batch(&[values])?;
        let result = acc.evaluate()?;

        assert_eq!(result, ScalarValue::Utf8View(Some("apple".to_string())));
        Ok(())
    }

    #[test]
    fn test_mode_accumulator_tie_utf8view() -> Result<()> {
        let mut acc = BytesModeAccumulator::new(&DataType::Utf8View, TieBreak::Any);
        let values: ArrayRef = Arc::new(GenericByteViewArray::from(vec![
            Some("apple"),
            Some("banana"),
            Some("apple"),
            Some("orange"),
            Some("banana"),
        ]));

        acc.update_batch(&[values])?;
        let result = acc.evaluate()?;

        assert_eq!(result, ScalarValue::Utf8View(Some("banana".to_string())));
        Ok(())
    }

    #[test]
    fn test_mode_accumulator_all_nulls_utf8view() -> Result<()> {
        let mut acc = BytesModeAccumulator::new(&DataType::Utf8View, TieBreak::Any);
        let values: ArrayRef = Arc::new(GenericByteViewArray::from(vec![
            None as Option<&str>,
            None,
            None,
        ]));

        acc.update_batch(&[values])?;
        let result = acc.evaluate()?;

        assert_eq!(result, ScalarValue::Utf8View(None));
        Ok(())
    }

    #[test]
    fn test_mode_accumulator_with_nulls_utf8view() -> Result<()> {
        let mut acc = BytesModeAccumulator::new(&DataType::Utf8View, TieBreak::Any);
        let values: ArrayRef = Arc::new(GenericByteViewArray::from(vec![
            Some("apple"),
            None,
            Some("banana"),
            Some("apple"),
            None,
            None,
            None,
            Some("banana"),
        ]));

        acc.update_batch(&[values])?;
        let result = acc.evaluate()?;

        assert_eq!(result, ScalarValue::Utf8View(Some("banana".to_string())));
        Ok(())
    }

    /// Ties between equally frequent values, broken as Spark 4.1 breaks them for
    /// `mode(col, false)` over one partition (`spark-sql --master 'local[1]'`).
    #[test]
    fn ties_are_broken_as_spark_breaks_them() -> Result<()> {
        use datafusion::arrow::array::{Float64Array, Int32Array, Int64Array};

        fn mode(accumulator: &mut dyn Accumulator, values: ArrayRef) -> Result<ScalarValue> {
            accumulator.update_batch(&[values])?;
            accumulator.evaluate()
        }
        let int = |values: Vec<i32>| -> Result<ScalarValue> {
            let mut accumulator =
                PrimitiveModeAccumulator::<Int32Type>::new(&DataType::Int32, TieBreak::Any);
            mode(&mut accumulator, Arc::new(Int32Array::from(values)))
        };
        assert_eq!(int(vec![-10, 0, 10])?, ScalarValue::Int32(Some(0)));
        assert_eq!(int(vec![1, 2, 3, 4, 5])?, ScalarValue::Int32(Some(4)));
        assert_eq!(int(vec![7, 3, 100, -1])?, ScalarValue::Int32(Some(100)));

        let mut longs = PrimitiveModeAccumulator::<Int64Type>::new(&DataType::Int64, TieBreak::Any);
        let result = mode(&mut longs, Arc::new(Int64Array::from(vec![1, 2, 3])))?;
        assert_eq!(result, ScalarValue::Int64(Some(1)));

        let mut doubles =
            FloatModeAccumulator::<Float64Type>::new(&DataType::Float64, TieBreak::Any);
        let result = mode(
            &mut doubles,
            Arc::new(Float64Array::from(vec![1.0, 2.0, 3.0])),
        )?;
        assert_eq!(result, ScalarValue::Float64(Some(2.0)));

        let mut strings = BytesModeAccumulator::new(&DataType::Utf8, TieBreak::Any);
        let result = mode(
            &mut strings,
            Arc::new(StringArray::from(vec!["a", "b", "c"])),
        )?;
        assert_eq!(result, ScalarValue::Utf8(Some("b".to_string())));
        Ok(())
    }

    fn permutations(values: &[f64]) -> Vec<Vec<f64>> {
        if values.len() <= 1 {
            return vec![values.to_vec()];
        }
        let mut all = vec![];
        for i in 0..values.len() {
            let mut rest = values.to_vec();
            let first = rest.remove(i);
            for mut permutation in permutations(&rest) {
                permutation.insert(0, first);
                all.push(permutation);
            }
        }
        all
    }

    /// Of floats that are as frequent as each other, the mode is one value, to the bit,
    /// whatever the order of the rows and however they are split into partitions: values are
    /// counted by their bits and ties broken in the order of `MIN` and `MAX`, or of Spark's hash
    /// map. In that map NaNs of either sign share a slot, so which of them comes first depends on
    /// the rows, and only that the mode is a NaN is checked.
    #[test]
    fn mode_of_floats_is_one_value_in_any_order() -> Result<()> {
        use datafusion::arrow::array::Float64Array;

        let nan = f64::NAN;
        let negative_nan = -f64::NAN;
        // Rows, and the mode with ties broken any way, to the lowest and to the highest.
        let cases: &[(&[f64], [f64; 3])] = &[
            (&[0.0, -0.0], [-0.0, -0.0, 0.0]),
            (&[nan, negative_nan, 1.0], [nan, 1.0, nan]),
            (&[nan, -0.0, 0.0, 0.0, -0.0], [-0.0, -0.0, 0.0]),
        ];
        for (rows, modes) in cases {
            for rows in permutations(rows) {
                let tie_breaks = [TieBreak::Any, TieBreak::Lowest, TieBreak::Highest];
                for (tie_break, expected) in tie_breaks.into_iter().zip(modes) {
                    for split in 0..=rows.len() {
                        let new = || {
                            FloatModeAccumulator::<Float64Type>::new(&DataType::Float64, tie_break)
                        };
                        let mut merged = new();
                        for part in [&rows[..split], &rows[split..]] {
                            let mut accumulator = new();
                            let part: ArrayRef = Arc::new(Float64Array::from(part.to_vec()));
                            accumulator.update_batch(&[part])?;
                            let state = accumulator
                                .state()?
                                .iter()
                                .map(|value| value.to_array())
                                .collect::<Result<Vec<_>>>()?;
                            merged.merge_batch(&state)?;
                        }
                        let result = merged.evaluate()?;
                        let any_nan = tie_break == TieBreak::Any && expected.is_nan();
                        assert!(
                            matches!(result, ScalarValue::Float64(Some(value)) if value.to_bits() == expected.to_bits() || (any_nan && value.is_nan())),
                            "{tie_break:?} of {rows:?} split at {split}: {result:?}"
                        );
                    }
                }
            }
        }
        Ok(())
    }
}
