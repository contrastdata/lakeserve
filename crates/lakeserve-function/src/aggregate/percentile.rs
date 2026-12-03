use std::fmt::Debug;
use std::hash::Hash;
use std::sync::Arc;

use datafusion::arrow;
use datafusion::arrow::array::{Array, ArrayRef, AsArray, RecordBatch, RecordBatchOptions};
use datafusion::arrow::datatypes::{
    DataType, Field, IntervalDayTime, IntervalMonthDayNano, IntervalUnit, Schema, TimeUnit,
};
use datafusion::common::cast::{
    as_duration_microsecond_array, as_duration_millisecond_array, as_duration_nanosecond_array,
    as_duration_second_array, as_float64_array, as_int64_array, as_interval_dt_array,
    as_interval_mdn_array, as_interval_ym_array, as_string_array,
};
use datafusion::common::{HashMap, ScalarValue};
use datafusion::error::Result;
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::utils::AggregateOrderSensitivity;
use datafusion::logical_expr::{Accumulator, AggregateUDFImpl, Signature, Volatility};
use datafusion::physical_expr::PhysicalExpr;
use datafusion_common::DataFusionError;
use datafusion_expr_common::columnar_value::ColumnarValue;
use lakeserve_common_datafusion::literal::LiteralValue;

use super::float_order;

/// The exact percentile (quantile) of a set of values: all values are collected and sorted,
/// then the percentile is interpolated linearly (numeric types) or taken at its position
/// (string types). Percentile 0.5 is the `median`.
///
/// Supported types:
/// - Numeric types (Int, Float, etc.) -> returns Float64 with linear interpolation
/// - String types (Utf8, Utf8View, LargeUtf8) -> returns the same string type
/// - Interval types -> returns the same interval type
/// - Duration types -> returns the same duration type
#[derive(PartialEq, Eq, Hash)]
pub struct PercentileFunction {
    signature: Signature,
}

impl Debug for PercentileFunction {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PercentileFunction")
            .field("signature", &self.signature)
            .finish()
    }
}

impl Default for PercentileFunction {
    fn default() -> Self {
        Self::new()
    }
}

impl PercentileFunction {
    pub fn new() -> Self {
        Self {
            signature: Signature::variadic_any(Volatility::Immutable),
        }
    }
}

impl AggregateUDFImpl for PercentileFunction {
    fn name(&self) -> &str {
        "percentile"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn order_sensitivity(&self) -> AggregateOrderSensitivity {
        // The values are sorted before a percentile is read from them.
        AggregateOrderSensitivity::Insensitive
    }

    fn follows_from_rows(&self) -> bool {
        // Floats are counted by their bits and sorted in a total order,
        // and the percentile is computed from the values at the ranks it picks.
        true
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        let is_array_percentiles = matches!(arg_types.get(1), Some(DataType::List(_)));

        let base_type = match &arg_types[0] {
            DataType::Utf8 => DataType::Utf8,
            DataType::Utf8View => DataType::Utf8View,
            DataType::LargeUtf8 => DataType::LargeUtf8,
            dt @ DataType::Interval(_) => dt.clone(),
            dt @ DataType::Duration(_) => dt.clone(),
            _ => DataType::Float64,
        };

        if is_array_percentiles {
            Ok(DataType::List(Arc::new(Field::new(
                "item", base_type, true,
            ))))
        } else {
            Ok(base_type)
        }
    }

    fn accumulator(&self, acc_args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let data_type = &acc_args.exprs[0].data_type(acc_args.schema)?;

        let expr: &Arc<dyn PhysicalExpr> = acc_args.exprs.get(1).ok_or_else(|| {
            DataFusionError::Execution(
                "percentile() requires a second argument (percentile value)".into(),
            )
        })?;

        let percentiles = match extract_percentiles_array(expr) {
            Ok(percentiles) => Percentiles::Many(percentiles),
            Err(_) => Percentiles::One(extract_literal(expr).map_err(|e| {
                DataFusionError::Execution(format!(
                    "Failed to extract percentile value in percentile(): {}",
                    e
                ))
            })?),
        };
        for percentile in percentiles.as_slice() {
            if !(0.0..=1.0).contains(percentile) {
                return Err(DataFusionError::Execution(format!(
                    "Percentile value {} is out of range [0.0, 1.0]",
                    percentile
                )));
            }
        }

        let accumulator: Box<dyn Accumulator> = match data_type {
            DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8 => Box::new(
                PercentileAccumulator::<String>::new(percentiles, data_type.clone()),
            ),
            DataType::Interval(_) | DataType::Duration(_) => Box::new(
                PercentileAccumulator::<i64>::new(percentiles, data_type.clone()),
            ),
            _ => Box::new(PercentileAccumulator::<FloatBits>::new(
                percentiles,
                DataType::Float64,
            )),
        };
        Ok(accumulator)
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<arrow::datatypes::FieldRef>> {
        let value_type = args.input_fields[0].data_type().clone();

        let storage_type = match &value_type {
            DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8 => DataType::Utf8,
            DataType::Interval(_) | DataType::Duration(_) => DataType::Int64,
            _ => DataType::Float64,
        };

        let values_list_type = DataType::List(Arc::new(Field::new("item", storage_type, true)));

        Ok(vec![Field::new("values", values_list_type, true).into()])
    }
}

/// One percentile, which gives one value, or a list of them, which gives a list.
#[derive(Debug)]
enum Percentiles {
    One(f64),
    Many(Vec<f64>),
}

impl Percentiles {
    fn as_slice(&self) -> &[f64] {
        match self {
            Percentiles::One(percentile) => std::slice::from_ref(percentile),
            Percentiles::Many(percentiles) => percentiles,
        }
    }
}

/// A value of the input, as it is counted, sorted and kept in the state.
trait PercentileValue: Clone + Eq + Hash + Debug + Send + Sync + 'static {
    /// The type of the items of the state list.
    const STATE_TYPE: DataType;

    /// Calls `f` with each non-null value of an input array of type `data_type`.
    fn for_each_input(array: &ArrayRef, data_type: &DataType, f: impl FnMut(Self)) -> Result<()>;

    /// Calls `f` with each non-null item of a state list.
    fn for_each_state(array: &ArrayRef, f: impl FnMut(Self)) -> Result<()>;

    fn state_item(&self) -> ScalarValue;

    fn sort(values: &mut [Self]);

    /// The value at `percentile` of `sorted`, which is not empty.
    fn at(sorted: &[Self], percentile: f64) -> Self;

    /// The result for `value` (NULL for `None`) of type `data_type`.
    fn to_scalar(value: Option<Self>, data_type: &DataType) -> Result<ScalarValue>;

    /// Memory held by the counted values outside the map.
    fn heap_size(_counts: &HashMap<Self, usize>) -> usize {
        0
    }
}

/// The rank of `percentile` in `len` sorted values, from 0 to `len - 1`.
fn rank(len: usize, percentile: f64) -> f64 {
    (len - 1) as f64 * percentile
}

enum Interpolated<T> {
    /// The rank is whole: the value at it.
    At(T),
    /// The rank is between two values: the linear interpolation between them.
    Between(f64),
}

/// Spark's linear interpolation at the rank of `percentile` in `sorted`, which is not empty.
fn interpolate<T: Clone>(
    sorted: &[T],
    percentile: f64,
    to_f64: impl Fn(&T) -> f64,
) -> Interpolated<T> {
    let pos = rank(sorted.len(), percentile);
    let lower_idx = pos.floor() as usize;
    let upper_idx = pos.ceil() as usize;
    if lower_idx == upper_idx {
        return Interpolated::At(sorted[lower_idx].clone());
    }
    let lower = to_f64(&sorted[lower_idx]);
    let upper = to_f64(&sorted[upper_idx]);
    let fraction = pos - lower_idx as f64;
    Interpolated::Between(lower + fraction * (upper - lower))
}

/// The bits of a numeric value cast to `Float64`, interpolated linearly. Zero and negative zero,
/// and NaNs of other bits, are counted apart, so that the values sorted are those of the rows,
/// whatever order they come in.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct FloatBits(u64);

impl FloatBits {
    fn value(self) -> f64 {
        f64::from_bits(self.0)
    }
}

impl PercentileValue for FloatBits {
    const STATE_TYPE: DataType = DataType::Float64;

    fn for_each_input(array: &ArrayRef, _data_type: &DataType, f: impl FnMut(Self)) -> Result<()> {
        let array = arrow::compute::cast(array, &DataType::Float64)?;
        Self::for_each_state(&array, f)
    }

    fn for_each_state(array: &ArrayRef, mut f: impl FnMut(Self)) -> Result<()> {
        for value in as_float64_array(array)?.iter().flatten() {
            f(Self(value.to_bits()));
        }
        Ok(())
    }

    fn state_item(&self) -> ScalarValue {
        ScalarValue::Float64(Some(self.value()))
    }

    fn sort(values: &mut [Self]) {
        values.sort_by(|a, b| float_order(a.value(), b.value()));
    }

    fn at(sorted: &[Self], percentile: f64) -> Self {
        match interpolate(sorted, percentile, |v| v.value()) {
            Interpolated::At(value) => value,
            Interpolated::Between(value) => Self(value.to_bits()),
        }
    }

    fn to_scalar(value: Option<Self>, _data_type: &DataType) -> Result<ScalarValue> {
        Ok(ScalarValue::Float64(value.map(Self::value)))
    }
}

/// A string, cast to `Utf8`; the result is the value nearest the rank, not interpolated.
impl PercentileValue for String {
    const STATE_TYPE: DataType = DataType::Utf8;

    fn for_each_input(array: &ArrayRef, _data_type: &DataType, f: impl FnMut(Self)) -> Result<()> {
        let array = arrow::compute::cast(array, &DataType::Utf8)?;
        Self::for_each_state(&array, f)
    }

    fn for_each_state(array: &ArrayRef, mut f: impl FnMut(Self)) -> Result<()> {
        for value in as_string_array(array)?.iter().flatten() {
            f(value.to_string());
        }
        Ok(())
    }

    fn state_item(&self) -> ScalarValue {
        ScalarValue::Utf8(Some(self.clone()))
    }

    fn sort(values: &mut [Self]) {
        values.sort();
    }

    fn at(sorted: &[Self], percentile: f64) -> Self {
        sorted[rank(sorted.len(), percentile).round() as usize].clone()
    }

    fn to_scalar(value: Option<Self>, data_type: &DataType) -> Result<ScalarValue> {
        Ok(match data_type {
            DataType::Utf8View => ScalarValue::Utf8View(value),
            DataType::LargeUtf8 => ScalarValue::LargeUtf8(value),
            _ => ScalarValue::Utf8(value),
        })
    }

    fn heap_size(counts: &HashMap<Self, usize>) -> usize {
        counts.keys().map(String::capacity).sum()
    }
}

const MILLIS_PER_DAY: i64 = 86_400_000;
const NANOS_PER_DAY: i64 = 86_400_000_000_000;
/// A month is taken as 30 days.
const NANOS_PER_MONTH: i64 = 30 * NANOS_PER_DAY;

fn unsupported_interval_type(data_type: &DataType) -> DataFusionError {
    DataFusionError::Execution(format!(
        "Unexpected data type for interval percentile: {data_type:?}"
    ))
}

/// An interval or duration as one integer: months, milliseconds (day-time), nanoseconds
/// (month-day-nano) or the duration's unit. The result is interpolated and rounded.
impl PercentileValue for i64 {
    const STATE_TYPE: DataType = DataType::Int64;

    fn for_each_input(
        array: &ArrayRef,
        data_type: &DataType,
        mut f: impl FnMut(Self),
    ) -> Result<()> {
        match data_type {
            DataType::Interval(IntervalUnit::YearMonth) => {
                for value in as_interval_ym_array(array)?.iter().flatten() {
                    f(value as i64);
                }
            }
            DataType::Interval(IntervalUnit::DayTime) => {
                for value in as_interval_dt_array(array)?.iter().flatten() {
                    f(value.days as i64 * MILLIS_PER_DAY + value.milliseconds as i64);
                }
            }
            DataType::Interval(IntervalUnit::MonthDayNano) => {
                for value in as_interval_mdn_array(array)?.iter().flatten() {
                    f(value.months as i64 * NANOS_PER_MONTH
                        + value.days as i64 * NANOS_PER_DAY
                        + value.nanoseconds);
                }
            }
            DataType::Duration(TimeUnit::Second) => {
                as_duration_second_array(array)?
                    .iter()
                    .flatten()
                    .for_each(f);
            }
            DataType::Duration(TimeUnit::Millisecond) => {
                as_duration_millisecond_array(array)?
                    .iter()
                    .flatten()
                    .for_each(f);
            }
            DataType::Duration(TimeUnit::Microsecond) => {
                as_duration_microsecond_array(array)?
                    .iter()
                    .flatten()
                    .for_each(f);
            }
            DataType::Duration(TimeUnit::Nanosecond) => {
                as_duration_nanosecond_array(array)?
                    .iter()
                    .flatten()
                    .for_each(f);
            }
            _ => return Err(unsupported_interval_type(data_type)),
        }
        Ok(())
    }

    fn for_each_state(array: &ArrayRef, f: impl FnMut(Self)) -> Result<()> {
        as_int64_array(array)?.iter().flatten().for_each(f);
        Ok(())
    }

    fn state_item(&self) -> ScalarValue {
        ScalarValue::Int64(Some(*self))
    }

    fn sort(values: &mut [Self]) {
        values.sort_unstable();
    }

    fn at(sorted: &[Self], percentile: f64) -> Self {
        match interpolate(sorted, percentile, |v| *v as f64) {
            Interpolated::At(value) => value,
            Interpolated::Between(value) => value.round() as i64,
        }
    }

    fn to_scalar(value: Option<Self>, data_type: &DataType) -> Result<ScalarValue> {
        Ok(match data_type {
            DataType::Interval(IntervalUnit::YearMonth) => {
                ScalarValue::IntervalYearMonth(value.map(|v| v as i32))
            }
            DataType::Interval(IntervalUnit::DayTime) => {
                ScalarValue::IntervalDayTime(value.map(|v| {
                    IntervalDayTime::new((v / MILLIS_PER_DAY) as i32, (v % MILLIS_PER_DAY) as i32)
                }))
            }
            DataType::Interval(IntervalUnit::MonthDayNano) => {
                ScalarValue::IntervalMonthDayNano(value.map(|v| {
                    let remaining = v % NANOS_PER_MONTH;
                    IntervalMonthDayNano::new(
                        (v / NANOS_PER_MONTH) as i32,
                        (remaining / NANOS_PER_DAY) as i32,
                        remaining % NANOS_PER_DAY,
                    )
                }))
            }
            DataType::Duration(TimeUnit::Second) => ScalarValue::DurationSecond(value),
            DataType::Duration(TimeUnit::Millisecond) => ScalarValue::DurationMillisecond(value),
            DataType::Duration(TimeUnit::Microsecond) => ScalarValue::DurationMicrosecond(value),
            DataType::Duration(TimeUnit::Nanosecond) => ScalarValue::DurationNanosecond(value),
            _ => return Err(unsupported_interval_type(data_type)),
        })
    }
}

/// How many times each value occurs, so that a retraction is a decrement.
#[derive(Debug)]
struct ValueCounts<V> {
    counts: HashMap<V, usize>,
    total: usize,
}

impl<V: Eq + Hash> ValueCounts<V> {
    fn add(&mut self, value: V) {
        *self.counts.entry(value).or_insert(0) += 1;
        self.total += 1;
    }

    fn remove(&mut self, value: V) {
        if let Some(count) = self.counts.get_mut(&value) {
            *count -= 1;
            self.total -= 1;
            if *count == 0 {
                self.counts.remove(&value);
            }
        }
    }
}

/// The exact percentiles of the values of one group. The state is the list of the values,
/// sorted, with items of type [`PercentileValue::STATE_TYPE`].
#[derive(Debug)]
struct PercentileAccumulator<V> {
    values: ValueCounts<V>,
    percentiles: Percentiles,
    /// The input type for intervals and durations, else the result type (of a list's items for
    /// many percentiles).
    data_type: DataType,
}

impl<V: PercentileValue> PercentileAccumulator<V> {
    fn new(percentiles: Percentiles, data_type: DataType) -> Self {
        Self {
            values: ValueCounts {
                counts: HashMap::new(),
                total: 0,
            },
            percentiles,
            data_type,
        }
    }

    fn sorted_values(&self) -> Vec<V> {
        let mut values = Vec::with_capacity(self.values.total);
        for (value, &count) in &self.values.counts {
            values.extend(std::iter::repeat_n(value.clone(), count));
        }
        V::sort(&mut values);
        values
    }
}

impl<V: PercentileValue> Accumulator for PercentileAccumulator<V> {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let Some(array) = values.first() else {
            return Ok(());
        };
        V::for_each_input(array, &self.data_type, |value| self.values.add(value))
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        let sorted = self.sorted_values();
        match &self.percentiles {
            Percentiles::One(percentile) => {
                let value = (!sorted.is_empty()).then(|| V::at(&sorted, *percentile));
                V::to_scalar(value, &self.data_type)
            }
            Percentiles::Many(_) if sorted.is_empty() => {
                Ok(ScalarValue::new_null_list(self.data_type.clone(), true, 1))
            }
            Percentiles::Many(percentiles) => {
                let results = percentiles
                    .iter()
                    .map(|&percentile| {
                        V::to_scalar(Some(V::at(&sorted, percentile)), &self.data_type)
                    })
                    .collect::<Result<Vec<_>>>()?;
                Ok(ScalarValue::List(ScalarValue::new_list_nullable(
                    &results,
                    &self.data_type,
                )))
            }
        }
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self)
            + self.values.counts.capacity() * std::mem::size_of::<(V, usize)>()
            + V::heap_size(&self.values.counts)
            + match &self.percentiles {
                Percentiles::One(_) => 0,
                Percentiles::Many(percentiles) => {
                    percentiles.capacity() * std::mem::size_of::<f64>()
                }
            }
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let values = self
            .sorted_values()
            .iter()
            .map(V::state_item)
            .collect::<Vec<_>>();
        Ok(vec![ScalarValue::List(ScalarValue::new_list_nullable(
            &values,
            &V::STATE_TYPE,
        ))])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let Some(lists) = states.first().and_then(|state| state.as_list_opt::<i32>()) else {
            return Ok(());
        };
        for values in lists.iter().flatten() {
            V::for_each_state(&values, |value| self.values.add(value))?;
        }
        Ok(())
    }

    fn retract_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let Some(array) = values.first() else {
            return Ok(());
        };
        V::for_each_input(array, &self.data_type, |value| self.values.remove(value))
    }

    fn supports_retract_batch(&self) -> bool {
        true
    }
}

/// A batch of one row and no columns, to evaluate a literal expression on.
fn one_row_batch() -> Result<RecordBatch> {
    Ok(RecordBatch::try_new_with_options(
        Arc::new(Schema::empty()),
        vec![],
        &RecordBatchOptions::default().with_row_count(Some(1)),
    )?)
}

/// Extract an array of f64 percentile values from a PhysicalExpr
fn extract_percentiles_array(expr: &Arc<dyn PhysicalExpr>) -> Result<Vec<f64>, DataFusionError> {
    let batch = one_row_batch()?;
    let col_val = expr.evaluate(&batch).map_err(|e| {
        DataFusionError::Execution(format!("Failed to evaluate percentile expression: {e}"))
    })?;

    let scalar = match col_val {
        ColumnarValue::Scalar(s) => s,
        ColumnarValue::Array(arr) => {
            if arr.is_empty() {
                return Err(DataFusionError::Execution(
                    "Cannot extract percentile from empty array".into(),
                ));
            }
            ScalarValue::try_from_array(arr.as_ref(), 0)?
        }
    };

    match scalar {
        ScalarValue::List(arr) => {
            if arr.is_empty() {
                return Err(DataFusionError::Execution(
                    "Percentiles array cannot be empty".into(),
                ));
            }

            let values = arr.values();

            // Use values.len() instead of arr.len() to get the number of elements in the list
            let mut percentiles = Vec::with_capacity(values.len());
            for i in 0..values.len() {
                if values.is_null(i) {
                    return Err(DataFusionError::Execution(format!(
                        "Percentiles array element at index {i} is NULL"
                    )));
                }

                let val_scalar = ScalarValue::try_from_array(values.as_ref(), i).map_err(|e| {
                    DataFusionError::Execution(format!(
                        "Failed to extract array element at index {i}: {e}"
                    ))
                })?;

                let percentile = scalar_to_f64(&val_scalar).map_err(|e| {
                    DataFusionError::Execution(format!(
                        "Failed to convert array element at index {i} (value: {val_scalar:?}) to f64: {e}"
                    ))
                })?;
                percentiles.push(percentile);
            }
            Ok(percentiles)
        }
        other => Err(DataFusionError::Execution(format!(
            "Expected List type for percentiles array, got: {other:?}"
        ))),
    }
}

/// Convert a ScalarValue to f64 (helper for percentile extraction)
fn scalar_to_f64(scalar: &ScalarValue) -> Result<f64, DataFusionError> {
    let percentile: f64 = match scalar {
        ScalarValue::Float64(Some(v)) => *v,
        ScalarValue::Float32(Some(v)) => *v as f64,
        ScalarValue::Float16(Some(v)) => f64::from(*v),
        ScalarValue::Int8(_)
        | ScalarValue::Int16(_)
        | ScalarValue::Int32(_)
        | ScalarValue::Int64(_)
        | ScalarValue::UInt8(_)
        | ScalarValue::UInt16(_)
        | ScalarValue::UInt32(_)
        | ScalarValue::UInt64(_) => {
            let int_val = LiteralValue(scalar).try_to_i64().map_err(|e| {
                DataFusionError::Execution(format!(
                    "Cannot convert percentile literal {:?} to integer: {}",
                    scalar, e
                ))
            })?;
            int_val as f64
        }
        ScalarValue::Decimal128(Some(v), _precision, scale) => {
            (*v as f64) / 10f64.powi(*scale as i32)
        }
        _ => {
            return Err(DataFusionError::Execution(format!(
                "Cannot convert percentile literal {:?} to f64",
                scalar
            )));
        }
    };
    Ok(percentile)
}

/// Extract a literal f64 value from a PhysicalExpr (for percentile parameter)
fn extract_literal(expr: &Arc<dyn PhysicalExpr>) -> Result<f64, DataFusionError> {
    let batch = one_row_batch()?;
    let col_val = expr.evaluate(&batch)?;
    let scalar = match col_val {
        ColumnarValue::Scalar(s) => s,
        ColumnarValue::Array(arr) => ScalarValue::try_from_array(arr.as_ref(), 0)?,
    };

    // Check if it's a List first - this should be handled by extract_percentiles_array
    if matches!(scalar, ScalarValue::List(_)) {
        return Err(DataFusionError::Execution(
            "Array of percentiles detected but not properly handled. Use array syntax: percentile(col, array(0.25, 0.5, 0.75))".into()
        ));
    }

    scalar_to_f64(&scalar)
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{
        DurationSecondArray, Float64Array, Int32Array, IntervalDayTimeArray,
        IntervalMonthDayNanoArray, LargeStringArray, StringViewArray,
    };

    use super::*;

    fn numeric(percentiles: Percentiles) -> PercentileAccumulator<FloatBits> {
        PercentileAccumulator::new(percentiles, DataType::Float64)
    }

    /// Evaluates an accumulator with `percentiles` merged from the state of `accumulator`.
    fn through_state<V: PercentileValue>(
        mut accumulator: PercentileAccumulator<V>,
        percentiles: Percentiles,
    ) -> Result<ScalarValue> {
        let mut merged =
            PercentileAccumulator::<V>::new(percentiles, accumulator.data_type.clone());
        merged.merge_batch(&[accumulator.state()?[0].to_array()?])?;
        merged.evaluate()
    }

    fn list(values: &[ScalarValue], data_type: &DataType) -> ScalarValue {
        ScalarValue::List(ScalarValue::new_list_nullable(values, data_type))
    }

    #[test]
    fn numeric_percentiles_interpolate_and_retract() -> Result<()> {
        let mut accumulator = numeric(Percentiles::Many(vec![0.0, 0.5, 1.0]));
        let rows: ArrayRef = Arc::new(Int32Array::from(vec![Some(3), Some(1), Some(2), None]));
        accumulator.update_batch(&[rows])?;
        let floats = |values: [f64; 3]| values.map(|v| ScalarValue::Float64(Some(v)));
        assert_eq!(
            accumulator.evaluate()?,
            list(&floats([1.0, 2.0, 3.0]), &DataType::Float64)
        );
        let retracted: ArrayRef = Arc::new(Int32Array::from(vec![3]));
        accumulator.retract_batch(&[retracted])?;
        assert_eq!(
            accumulator.evaluate()?,
            list(&floats([1.0, 1.5, 2.0]), &DataType::Float64)
        );

        assert_eq!(
            numeric(Percentiles::One(0.5)).evaluate()?,
            ScalarValue::Float64(None)
        );
        assert_eq!(
            numeric(Percentiles::Many(vec![0.5])).evaluate()?,
            ScalarValue::new_null_list(DataType::Float64, true, 1)
        );
        Ok(())
    }

    #[test]
    fn string_percentiles_take_the_nearest_value() -> Result<()> {
        let mut accumulator =
            PercentileAccumulator::<String>::new(Percentiles::One(0.5), DataType::Utf8View);
        let rows: ArrayRef = Arc::new(StringViewArray::from(vec!["b", "a", "d", "c"]));
        accumulator.update_batch(&[rows])?;
        assert_eq!(
            accumulator.evaluate()?,
            ScalarValue::Utf8View(Some("c".to_string()))
        );

        let many = || Percentiles::Many(vec![0.0, 0.4, 1.0]);
        let mut accumulator = PercentileAccumulator::<String>::new(many(), DataType::LargeUtf8);
        let rows: ArrayRef = Arc::new(LargeStringArray::from(vec!["b", "a", "d", "c"]));
        accumulator.update_batch(&[rows])?;
        let expected = ["a", "b", "d"].map(|v| ScalarValue::LargeUtf8(Some(v.to_string())));
        assert_eq!(
            through_state(accumulator, many())?,
            list(&expected, &DataType::LargeUtf8)
        );

        let mut empty =
            PercentileAccumulator::<String>::new(Percentiles::One(0.5), DataType::LargeUtf8);
        assert_eq!(empty.evaluate()?, ScalarValue::LargeUtf8(None));
        Ok(())
    }

    #[test]
    fn interval_percentiles_round_to_the_unit() -> Result<()> {
        let day_time = DataType::Interval(IntervalUnit::DayTime);
        let mut accumulator = PercentileAccumulator::<i64>::new(Percentiles::One(0.5), day_time);
        let rows: ArrayRef = Arc::new(IntervalDayTimeArray::from(vec![
            IntervalDayTime::new(0, 0),
            IntervalDayTime::new(1, 1),
        ]));
        accumulator.update_batch(&[rows])?;
        assert_eq!(
            accumulator.evaluate()?,
            ScalarValue::IntervalDayTime(Some(IntervalDayTime::new(0, 43_200_001)))
        );

        let month_day_nano = DataType::Interval(IntervalUnit::MonthDayNano);
        let mut accumulator =
            PercentileAccumulator::<i64>::new(Percentiles::One(1.0), month_day_nano);
        let rows: ArrayRef = Arc::new(IntervalMonthDayNanoArray::from(vec![
            IntervalMonthDayNano::new(0, 0, 0),
            IntervalMonthDayNano::new(1, 2, 3),
        ]));
        accumulator.update_batch(&[rows])?;
        assert_eq!(
            accumulator.evaluate()?,
            ScalarValue::IntervalMonthDayNano(Some(IntervalMonthDayNano::new(1, 2, 3)))
        );

        let seconds = DataType::Duration(TimeUnit::Second);
        let many = || Percentiles::Many(vec![0.25, 1.0]);
        let mut accumulator = PercentileAccumulator::<i64>::new(many(), seconds.clone());
        let rows: ArrayRef = Arc::new(DurationSecondArray::from(vec![Some(0), Some(10), None]));
        accumulator.update_batch(&[rows])?;
        let expected = [3, 10].map(|v| ScalarValue::DurationSecond(Some(v)));
        assert_eq!(
            through_state(accumulator, many())?,
            list(&expected, &seconds)
        );

        let mut empty = PercentileAccumulator::<i64>::new(many(), seconds.clone());
        assert_eq!(
            empty.evaluate()?,
            ScalarValue::new_null_list(seconds, true, 1)
        );
        let year_month = DataType::Interval(IntervalUnit::YearMonth);
        let mut empty = PercentileAccumulator::<i64>::new(Percentiles::One(0.5), year_month);
        assert_eq!(empty.evaluate()?, ScalarValue::IntervalYearMonth(None));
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

    /// The exact percentile of floats is one value, to the bit, whatever the order of the rows
    /// and however they are split into partitions: zero and negative zero are counted apart and
    /// sorted as `MIN` and `MAX` order them, and NaNs of either sign above every number.
    #[test]
    fn percentile_of_floats_is_one_value_in_any_order() -> Result<()> {
        let nan = f64::NAN;
        let negative_nan = -f64::NAN;
        // Rows, a percentile, and the value at it.
        let cases: &[(&[f64], f64, f64)] = &[
            (&[-0.0, 0.0, -0.0], 0.5, -0.0),
            (&[0.0, -0.0, 0.0], 0.5, 0.0),
            (&[nan, negative_nan, 1.0], 0.0, 1.0),
            (&[nan, negative_nan, 1.0], 0.5, negative_nan),
            (&[nan, negative_nan, 1.0], 1.0, nan),
        ];
        for (rows, percentile, expected) in cases {
            for rows in permutations(rows) {
                for split in 0..=rows.len() {
                    let mut merged = numeric(Percentiles::One(*percentile));
                    for part in [&rows[..split], &rows[split..]] {
                        let mut accumulator = numeric(Percentiles::One(*percentile));
                        let part: ArrayRef = Arc::new(Float64Array::from(part.to_vec()));
                        accumulator.update_batch(&[part])?;
                        merged.merge_batch(&[accumulator.state()?[0].to_array()?])?;
                    }
                    let result = merged.evaluate()?;
                    assert!(
                        matches!(result, ScalarValue::Float64(Some(value)) if value.to_bits() == expected.to_bits()),
                        "{rows:?} split at {split}, percentile {percentile}: {result:?}"
                    );
                }
            }
        }
        Ok(())
    }
}
