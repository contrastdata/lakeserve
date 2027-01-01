use std::cmp::Ordering;
use std::fmt::Debug;
use std::hash::Hash;
use std::ops::Range;
use std::sync::Arc;

use datafusion::arrow;
use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BooleanArray, Float64Array, Int64Array, LargeStringArray, ListArray,
    RecordBatch, RecordBatchOptions, StringArray, StringViewArray,
};
use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer};
use datafusion::arrow::datatypes::{
    DataType, DurationMicrosecondType, DurationMillisecondType, DurationNanosecondType,
    DurationSecondType, Field, IntervalDayTime, IntervalDayTimeType, IntervalMonthDayNano,
    IntervalMonthDayNanoType, IntervalUnit, IntervalYearMonthType, Schema, TimeUnit,
};
use datafusion::common::{HashMap, ScalarValue};
use datafusion::error::Result;
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::utils::AggregateOrderSensitivity;
use datafusion::logical_expr::{
    Accumulator, AggregateUDFImpl, EmitTo, GroupsAccumulator, Signature, Volatility,
};
use datafusion::physical_expr::PhysicalExpr;
use datafusion_common::utils::proxy::VecAllocExt;
use datafusion_common::{DataFusionError, internal_err};
use datafusion_expr_common::columnar_value::ColumnarValue;
use datafusion_functions_aggregate_common::frames::walk_frames;
use lakeserve_common_datafusion::literal::LiteralValue;

use self::weighted::{WeightedPercentileAccumulator, frequencies_state_field};
use super::float_order;
use super::utils::filtered_null_mask;

mod weighted;

/// The exact percentile (quantile) of a set of values: all values are collected, those at the
/// ranks that the percentile lies between are selected, and it is interpolated linearly between
/// them (numeric types) or taken at its position (string types). Percentile 0.5 is the `median`.
///
/// Supported types:
/// - Numeric types (Int, Float, etc.) -> returns Float64 with linear interpolation
/// - String types (Utf8, Utf8View, LargeUtf8) -> returns the same string type
/// - Interval types -> returns the same interval type
/// - Duration types -> returns the same duration type
///
/// A third argument is the frequency of each value.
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

    /// The accumulator for values with frequencies, if the call has them.
    fn weighted_accumulator(acc_args: &AccumulatorArgs) -> Result<Option<Box<dyn Accumulator>>> {
        if acc_args.exprs.len() < 3 {
            return Ok(None);
        }
        let (percentiles, data_type) = percentile_args(acc_args)?;
        let distinct = acc_args.is_distinct;
        Ok(Some(match &data_type {
            DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8 => Box::new(
                WeightedPercentileAccumulator::<String>::new(percentiles, data_type, distinct),
            ),
            DataType::Interval(_) | DataType::Duration(_) => Box::new(
                WeightedPercentileAccumulator::<i64>::new(percentiles, data_type, distinct),
            ),
            _ => Box::new(WeightedPercentileAccumulator::<FloatBits>::new(
                percentiles,
                data_type,
                distinct,
            )),
        }))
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

        let base_type = result_type(&arg_types[0]);

        if is_array_percentiles {
            Ok(DataType::List(Arc::new(Field::new(
                "item", base_type, true,
            ))))
        } else {
            Ok(base_type)
        }
    }

    fn accumulator(&self, acc_args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        if let Some(accumulator) = Self::weighted_accumulator(&acc_args)? {
            return Ok(accumulator);
        }
        let (percentiles, data_type) = percentile_args(&acc_args)?;
        let distinct = acc_args.is_distinct;
        Ok(match &data_type {
            DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8 => Box::new(
                PercentileAccumulator::<String>::new(percentiles, data_type)
                    .with_distinct(distinct),
            ),
            DataType::Interval(_) | DataType::Duration(_) => Box::new(
                PercentileAccumulator::<i64>::new(percentiles, data_type).with_distinct(distinct),
            ),
            _ => Box::new(
                PercentileAccumulator::<FloatBits>::new(percentiles, data_type)
                    .with_distinct(distinct),
            ),
        })
    }

    fn create_sliding_accumulator(
        &self,
        acc_args: AccumulatorArgs,
    ) -> Result<Box<dyn Accumulator>> {
        if let Some(accumulator) = Self::weighted_accumulator(&acc_args)? {
            return Ok(accumulator);
        }
        let (percentiles, data_type) = percentile_args(&acc_args)?;
        let distinct = acc_args.is_distinct;
        Ok(match &data_type {
            DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8 => Box::new(
                SlidingPercentileAccumulator::<String>::new(percentiles, data_type)
                    .with_distinct(distinct),
            ),
            DataType::Interval(_) | DataType::Duration(_) => Box::new(
                SlidingPercentileAccumulator::<i64>::new(percentiles, data_type)
                    .with_distinct(distinct),
            ),
            _ => Box::new(
                SlidingPercentileAccumulator::<FloatBits>::new(percentiles, data_type)
                    .with_distinct(distinct),
            ),
        })
    }

    fn groups_accumulator_supported(&self, args: AccumulatorArgs) -> bool {
        args.exprs.len() < 3
    }

    fn create_groups_accumulator(
        &self,
        acc_args: AccumulatorArgs,
    ) -> Result<Box<dyn GroupsAccumulator>> {
        let (percentiles, data_type) = percentile_args(&acc_args)?;
        let distinct = acc_args.is_distinct;
        Ok(match &data_type {
            DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8 => Box::new(
                PercentileGroupsAccumulator::<String>::new(percentiles, data_type)
                    .with_distinct(distinct),
            ),
            DataType::Interval(_) | DataType::Duration(_) => Box::new(
                PercentileGroupsAccumulator::<i64>::new(percentiles, data_type)
                    .with_distinct(distinct),
            ),
            _ => Box::new(
                PercentileGroupsAccumulator::<FloatBits>::new(percentiles, data_type)
                    .with_distinct(distinct),
            ),
        })
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<arrow::datatypes::FieldRef>> {
        let storage_type = match result_type(args.input_fields[0].data_type()) {
            DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8 => DataType::Utf8,
            DataType::Interval(_) | DataType::Duration(_) => DataType::Int64,
            _ => DataType::Float64,
        };

        let values_list_type = DataType::List(Arc::new(Field::new("item", storage_type, true)));

        let mut fields = vec![Field::new("values", values_list_type, true).into()];
        if args.input_fields.len() > 2 {
            fields.push(frequencies_state_field());
        }
        Ok(fields)
    }
}

/// The type that a percentile of values of type `data_type` is given as: the same for strings,
/// intervals and durations, else `Float64`. A dictionary is as its values.
fn result_type(data_type: &DataType) -> DataType {
    match data_type {
        DataType::Dictionary(_, values) => result_type(values),
        DataType::Utf8
        | DataType::Utf8View
        | DataType::LargeUtf8
        | DataType::Interval(_)
        | DataType::Duration(_) => data_type.clone(),
        _ => DataType::Float64,
    }
}

/// The percentiles that a call asks for, and the [`result_type`] of its values.
fn percentile_args(acc_args: &AccumulatorArgs) -> Result<(Percentiles, DataType)> {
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

    let data_type = result_type(&acc_args.exprs[0].data_type(acc_args.schema)?);
    Ok((percentiles, data_type))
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

    fn heap_size(&self) -> usize {
        match self {
            Percentiles::One(_) => 0,
            Percentiles::Many(percentiles) => percentiles.allocated_size(),
        }
    }

    /// One row for each group, from the values at the percentiles of each group in turn, which
    /// are `None` for a group without values: NULL, whether the result is a value or a list.
    /// `has_values` tells which groups have values. A list of no percentiles is NULL too.
    fn results<V: PercentileValue>(
        &self,
        values: Vec<Option<V>>,
        has_values: impl Iterator<Item = bool>,
        data_type: &DataType,
    ) -> Result<ArrayRef> {
        match self {
            Percentiles::One(_) => V::to_result(values, data_type),
            Percentiles::Many(percentiles) => {
                let nulls =
                    NullBuffer::from_iter(has_values.map(|valid| valid && !percentiles.is_empty()));
                let lengths = nulls
                    .iter()
                    .map(|valid| if valid { percentiles.len() } else { 0 });
                let offsets = list_offsets(lengths)?;
                let values = values.into_iter().filter(Option::is_some).collect();
                Ok(Arc::new(ListArray::try_new(
                    list_item(data_type.clone()),
                    offsets,
                    V::to_result(values, data_type)?,
                    Some(nulls).filter(|nulls| nulls.null_count() > 0),
                )?))
            }
        }
    }
}

fn list_item(data_type: DataType) -> Arc<Field> {
    Arc::new(Field::new("item", data_type, true))
}

/// The offsets of lists of the given lengths, or an error if there are more items than a list
/// array can address.
fn list_offsets(lengths: impl Iterator<Item = usize>) -> Result<OffsetBuffer<i32>> {
    let mut end = 0_usize;
    let mut offsets = Vec::with_capacity(lengths.size_hint().0 + 1);
    offsets.push(0_i32);
    for length in lengths {
        end += length;
        offsets.push(i32::try_from(end).map_err(|_| {
            DataFusionError::Execution(format!(
                "percentile() cannot pass on more than {} values at once",
                i32::MAX
            ))
        })?);
    }
    Ok(OffsetBuffer::new(offsets.into()))
}

/// A value of the input, as it is collected, ordered and kept in the state.
trait PercentileValue: Clone + Default + Eq + Hash + Debug + Send + Sync + 'static {
    /// An array of values, which is the type of the items of the state list.
    type Array: Array + 'static;

    /// The values of an input array of type `data_type`.
    fn from_input(array: &ArrayRef, data_type: &DataType) -> Result<ArrayRef>;

    fn get(array: &Self::Array, index: usize) -> Self;

    fn to_state(values: Vec<Self>) -> ArrayRef;

    /// The order of the values. Equal values cannot be told apart.
    fn compare(&self, other: &Self) -> Ordering;

    /// Makes equal values that differ in their bits the same, as `DISTINCT` sees them.
    fn normalize(&mut self) {}

    /// The value at `percentile` of `len` values, at least one. `sorted` returns the value that
    /// sorting puts at a rank, and is only asked for those around `percentile`.
    fn at<'a>(len: usize, sorted: impl Fn(usize) -> &'a Self, percentile: f64) -> Self;

    /// An array of type `data_type` of the results.
    fn to_result(values: Vec<Option<Self>>, data_type: &DataType) -> Result<ArrayRef>;

    /// One result of type `data_type`.
    fn to_scalar(value: Option<Self>, data_type: &DataType) -> Result<ScalarValue> {
        ScalarValue::try_from_array(&Self::to_result(vec![value], data_type)?, 0)
    }

    /// Memory held by the value itself outside the collection it is in.
    fn heap_size(&self) -> usize {
        0
    }

    fn heap_size_of<'a>(values: impl Iterator<Item = &'a Self>) -> usize {
        if std::mem::needs_drop::<Self>() {
            values.map(Self::heap_size).sum()
        } else {
            0
        }
    }
}

/// The values of an array that [`PercentileValue::from_input`] gave, or of a state's items.
fn value_array<V: PercentileValue>(array: &ArrayRef) -> Result<&V::Array> {
    array.as_any().downcast_ref::<V::Array>().ok_or_else(|| {
        DataFusionError::Internal(format!(
            "unexpected type of percentile values: {}",
            array.data_type()
        ))
    })
}

/// Calls `f` with each row of `array` that is not null in `nulls`, and its value.
fn for_each_value<V: PercentileValue>(
    array: &V::Array,
    nulls: Option<&NullBuffer>,
    mut f: impl FnMut(usize, V),
) {
    match nulls.filter(|nulls| nulls.null_count() > 0) {
        Some(nulls) => nulls
            .valid_indices()
            .for_each(|row| f(row, V::get(array, row))),
        None => (0..array.len()).for_each(|row| f(row, V::get(array, row))),
    }
}

/// Calls `f` with each non-null value of an input array of type `data_type`.
fn for_each_input<V: PercentileValue>(
    array: &ArrayRef,
    data_type: &DataType,
    mut f: impl FnMut(V),
) -> Result<()> {
    let array = V::from_input(array, data_type)?;
    for_each_value(value_array::<V>(&array)?, array.nulls(), |_, value| {
        f(value)
    });
    Ok(())
}

/// Calls `f` with each value of the lists of a state, and the row of its list.
fn for_each_state<V: PercentileValue>(
    states: &[ArrayRef],
    mut f: impl FnMut(usize, V),
) -> Result<()> {
    let Some(lists) = states.first().and_then(|state| state.as_list_opt::<i32>()) else {
        return Ok(());
    };
    let items = value_array::<V>(lists.values())?;
    for row in 0..lists.len() {
        if lists.is_null(row) {
            continue;
        }
        let offsets = lists.value_offsets();
        for index in offsets[row] as usize..offsets[row + 1] as usize {
            if items.is_valid(index) {
                f(row, V::get(items, index));
            }
        }
    }
    Ok(())
}

/// Moves to each of `ranks`, which are distinct and ascending, the value that sorting `values`
/// puts there. `values` starts at rank `start`. The cost grows with the logarithm of the number
/// of ranks, up to that of a sort.
fn select_ranks<V: PercentileValue>(values: &mut [V], start: usize, ranks: &[usize]) {
    let middle = ranks.len() / 2;
    let Some(&rank) = ranks.get(middle) else {
        return;
    };
    let (below, _, above) = values.select_nth_unstable_by(rank - start, V::compare);
    select_ranks(below, start, &ranks[..middle]);
    select_ranks(above, rank + 1, &ranks[middle + 1..]);
}

/// Moves one of each of the distinct `values` to the front, and returns how many there are.
fn move_distinct_first<V: PercentileValue>(values: &mut [V]) -> usize {
    for value in values.iter_mut() {
        value.normalize();
    }
    values.sort_unstable_by(V::compare);
    let mut len = 0;
    for index in 0..values.len() {
        if len == 0 || values[index] != values[len - 1] {
            values.swap(index, len);
            len += 1;
        }
    }
    len
}

/// Pushes to `results` the value at each of `percentiles` of `values`, which it reorders: `None`
/// for each if there are no values. If `distinct`, equal values count once. `ranks` is scratch
/// space.
fn push_percentiles<V: PercentileValue>(
    mut values: &mut [V],
    percentiles: &[f64],
    distinct: bool,
    ranks: &mut Vec<usize>,
    results: &mut Vec<Option<V>>,
) {
    if values.is_empty() {
        results.extend(percentiles.iter().map(|_| None));
        return;
    }
    if distinct {
        let len = move_distinct_first(values);
        values = &mut values[..len];
    }
    ranks.clear();
    for &percentile in percentiles {
        let rank = rank(values.len(), percentile);
        ranks.extend([rank.floor() as usize, rank.ceil() as usize]);
    }
    ranks.sort_unstable();
    ranks.dedup();
    select_ranks(values, 0, ranks);
    results.extend(
        percentiles
            .iter()
            .map(|&percentile| Some(V::at(values.len(), |rank| &values[rank], percentile))),
    );
}

/// The result for one group, whose `values` it reorders.
fn evaluate_one<V: PercentileValue>(
    mut values: &mut [V],
    percentiles: &Percentiles,
    distinct: bool,
    data_type: &DataType,
) -> Result<ScalarValue> {
    if let Percentiles::One(percentile) = percentiles {
        // Called for each row of a window, so without the arrays that groups are given in
        if distinct {
            let len = move_distinct_first(values);
            values = &mut values[..len];
        }
        let value = (!values.is_empty()).then(|| {
            let rank = rank(values.len(), *percentile);
            let ranks = [rank.floor() as usize, rank.ceil() as usize];
            let count = if ranks[0] == ranks[1] { 1 } else { 2 };
            select_ranks(values, 0, &ranks[..count]);
            V::at(values.len(), |rank| &values[rank], *percentile)
        });
        return V::to_scalar(value, data_type);
    }
    let has_values = std::iter::once(!values.is_empty());
    let mut results = vec![];
    push_percentiles(
        values,
        percentiles.as_slice(),
        distinct,
        &mut vec![],
        &mut results,
    );
    ScalarValue::try_from_array(&percentiles.results(results, has_values, data_type)?, 0)
}

/// The state of one group.
fn state_one<V: PercentileValue>(values: Vec<V>) -> Result<Vec<ScalarValue>> {
    let offsets = list_offsets(std::iter::once(values.len()))?;
    let items = V::to_state(values);
    Ok(vec![ScalarValue::List(Arc::new(ListArray::try_new(
        list_item(items.data_type().clone()),
        offsets,
        items,
        None,
    )?))])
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

/// Spark's linear interpolation at the rank of `percentile`, for [`PercentileValue::at`].
fn interpolate<'a, T: Clone + 'a>(
    len: usize,
    sorted: impl Fn(usize) -> &'a T,
    percentile: f64,
    to_f64: impl Fn(&T) -> f64,
) -> Interpolated<T> {
    let pos = rank(len, percentile);
    let lower_idx = pos.floor() as usize;
    let upper_idx = pos.ceil() as usize;
    if lower_idx == upper_idx {
        return Interpolated::At(sorted(lower_idx).clone());
    }
    let lower = to_f64(sorted(lower_idx));
    let upper = to_f64(sorted(upper_idx));
    let fraction = pos - lower_idx as f64;
    Interpolated::Between(lower + fraction * (upper - lower))
}

/// The bits of a numeric value cast to `Float64`, interpolated linearly. Zero and negative zero,
/// and NaNs of other bits, are counted apart, so that the values sorted are those of the rows,
/// whatever order they come in.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
struct FloatBits(u64);

impl FloatBits {
    fn value(self) -> f64 {
        f64::from_bits(self.0)
    }
}

impl PercentileValue for FloatBits {
    type Array = Float64Array;

    fn from_input(array: &ArrayRef, _data_type: &DataType) -> Result<ArrayRef> {
        Ok(arrow::compute::cast(array, &DataType::Float64)?)
    }

    fn get(array: &Float64Array, index: usize) -> Self {
        Self(array.value(index).to_bits())
    }

    fn to_state(values: Vec<Self>) -> ArrayRef {
        Arc::new(Float64Array::from_iter_values(
            values.into_iter().map(Self::value),
        ))
    }

    fn compare(&self, other: &Self) -> Ordering {
        float_order(self.value(), other.value())
    }

    fn normalize(&mut self) {
        let value = self.value();
        if value == 0.0 {
            *self = Self(0.0_f64.to_bits());
        } else if value.is_nan() {
            *self = Self(f64::NAN.to_bits());
        }
    }

    fn at<'a>(len: usize, sorted: impl Fn(usize) -> &'a Self, percentile: f64) -> Self {
        match interpolate(len, sorted, percentile, |v| v.value()) {
            Interpolated::At(value) => value,
            Interpolated::Between(value) => Self(value.to_bits()),
        }
    }

    fn to_result(values: Vec<Option<Self>>, _data_type: &DataType) -> Result<ArrayRef> {
        Ok(Arc::new(Float64Array::from_iter(
            values.into_iter().map(|value| value.map(Self::value)),
        )))
    }

    fn to_scalar(value: Option<Self>, _data_type: &DataType) -> Result<ScalarValue> {
        Ok(ScalarValue::Float64(value.map(Self::value)))
    }
}

/// A string, cast to `Utf8`; the result is the value nearest the rank, not interpolated.
impl PercentileValue for String {
    type Array = StringArray;

    fn from_input(array: &ArrayRef, _data_type: &DataType) -> Result<ArrayRef> {
        Ok(arrow::compute::cast(array, &DataType::Utf8)?)
    }

    fn get(array: &StringArray, index: usize) -> Self {
        array.value(index).to_string()
    }

    fn to_state(values: Vec<Self>) -> ArrayRef {
        Arc::new(StringArray::from_iter_values(values))
    }

    fn compare(&self, other: &Self) -> Ordering {
        self.cmp(other)
    }

    fn at<'a>(len: usize, sorted: impl Fn(usize) -> &'a Self, percentile: f64) -> Self {
        sorted(rank(len, percentile).round() as usize).clone()
    }

    fn to_result(values: Vec<Option<Self>>, data_type: &DataType) -> Result<ArrayRef> {
        Ok(match data_type {
            DataType::Utf8View => Arc::new(StringViewArray::from_iter(values)),
            DataType::LargeUtf8 => Arc::new(LargeStringArray::from_iter(values)),
            _ => Arc::new(StringArray::from_iter(values)),
        })
    }

    fn heap_size(&self) -> usize {
        self.capacity()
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
    type Array = Int64Array;

    fn from_input(array: &ArrayRef, data_type: &DataType) -> Result<ArrayRef> {
        // The values of a dictionary
        let array = arrow::compute::cast(array, data_type)?;
        let values: Int64Array = match data_type {
            DataType::Interval(IntervalUnit::YearMonth) => array
                .as_primitive::<IntervalYearMonthType>()
                .unary(i64::from),
            DataType::Interval(IntervalUnit::DayTime) => array
                .as_primitive::<IntervalDayTimeType>()
                .unary(|value| value.days as i64 * MILLIS_PER_DAY + value.milliseconds as i64),
            DataType::Interval(IntervalUnit::MonthDayNano) => array
                .as_primitive::<IntervalMonthDayNanoType>()
                .unary(|value| {
                    value.months as i64 * NANOS_PER_MONTH
                        + value.days as i64 * NANOS_PER_DAY
                        + value.nanoseconds
                }),
            DataType::Duration(TimeUnit::Second) => {
                array.as_primitive::<DurationSecondType>().unary(|v| v)
            }
            DataType::Duration(TimeUnit::Millisecond) => {
                array.as_primitive::<DurationMillisecondType>().unary(|v| v)
            }
            DataType::Duration(TimeUnit::Microsecond) => {
                array.as_primitive::<DurationMicrosecondType>().unary(|v| v)
            }
            DataType::Duration(TimeUnit::Nanosecond) => {
                array.as_primitive::<DurationNanosecondType>().unary(|v| v)
            }
            _ => return Err(unsupported_interval_type(data_type)),
        };
        Ok(Arc::new(values))
    }

    fn get(array: &Int64Array, index: usize) -> Self {
        array.value(index)
    }

    fn to_state(values: Vec<Self>) -> ArrayRef {
        Arc::new(Int64Array::from(values))
    }

    fn compare(&self, other: &Self) -> Ordering {
        self.cmp(other)
    }

    fn at<'a>(len: usize, sorted: impl Fn(usize) -> &'a Self, percentile: f64) -> Self {
        match interpolate(len, sorted, percentile, |v| *v as f64) {
            Interpolated::At(value) => value,
            Interpolated::Between(value) => value.round() as i64,
        }
    }

    fn to_result(values: Vec<Option<Self>>, data_type: &DataType) -> Result<ArrayRef> {
        let values = Int64Array::from(values);
        Ok(match data_type {
            DataType::Interval(IntervalUnit::YearMonth) => {
                Arc::new(values.unary::<_, IntervalYearMonthType>(|v| v as i32))
            }
            DataType::Interval(IntervalUnit::DayTime) => {
                Arc::new(values.unary::<_, IntervalDayTimeType>(|v| {
                    IntervalDayTime::new((v / MILLIS_PER_DAY) as i32, (v % MILLIS_PER_DAY) as i32)
                }))
            }
            DataType::Interval(IntervalUnit::MonthDayNano) => {
                Arc::new(values.unary::<_, IntervalMonthDayNanoType>(|v| {
                    let remaining = v % NANOS_PER_MONTH;
                    IntervalMonthDayNano::new(
                        (v / NANOS_PER_MONTH) as i32,
                        (remaining / NANOS_PER_DAY) as i32,
                        remaining % NANOS_PER_DAY,
                    )
                }))
            }
            DataType::Duration(TimeUnit::Second) => {
                Arc::new(values.reinterpret_cast::<DurationSecondType>())
            }
            DataType::Duration(TimeUnit::Millisecond) => {
                Arc::new(values.reinterpret_cast::<DurationMillisecondType>())
            }
            DataType::Duration(TimeUnit::Microsecond) => {
                Arc::new(values.reinterpret_cast::<DurationMicrosecondType>())
            }
            DataType::Duration(TimeUnit::Nanosecond) => {
                Arc::new(values.reinterpret_cast::<DurationNanosecondType>())
            }
            _ => return Err(unsupported_interval_type(data_type)),
        })
    }
}

/// The values in a window frame in order, in chunks, so that a value that enters or leaves the
/// frame moves few others.
#[derive(Debug)]
struct SortedValues<V> {
    /// None of them is empty.
    chunks: Vec<Vec<V>>,
    len: usize,
}

impl<V> Default for SortedValues<V> {
    fn default() -> Self {
        Self {
            chunks: vec![],
            len: 0,
        }
    }
}

impl<V: PercentileValue> SortedValues<V> {
    const MAX_CHUNK: usize = 1024;

    fn clear(&mut self) {
        self.chunks.clear();
        self.len = 0;
    }

    /// The first chunk that ends with `value` or a greater one.
    fn chunk_of(&self, value: &V) -> usize {
        self.chunks
            .partition_point(|chunk| chunk.last().is_some_and(|last| last.compare(value).is_lt()))
    }

    fn insert(&mut self, value: V) {
        self.len += 1;
        // A value greater than all others goes to the end of the last chunk.
        let index = self
            .chunk_of(&value)
            .min(self.chunks.len().saturating_sub(1));
        let Some(chunk) = self.chunks.get_mut(index) else {
            self.chunks.push(vec![value]);
            return;
        };
        let position = chunk.partition_point(|other| other.compare(&value).is_lt());
        chunk.insert(position, value);
        if chunk.len() > Self::MAX_CHUNK {
            let above = chunk.split_off(chunk.len() / 2);
            self.chunks.insert(index + 1, above);
        }
    }

    fn remove(&mut self, value: &V) -> Result<()> {
        let index = self.chunk_of(value);
        if let Some(chunk) = self.chunks.get_mut(index) {
            let position = chunk.partition_point(|other| other.compare(value).is_lt());
            if chunk
                .get(position)
                .is_some_and(|other| other.compare(value).is_eq())
            {
                chunk.remove(position);
                if chunk.is_empty() {
                    self.chunks.remove(index);
                }
                self.len -= 1;
                return Ok(());
            }
        }
        internal_err!("a value left a window frame that it was not in")
    }

    /// The value at `rank`, which is less than `len`.
    fn at(&self, mut rank: usize) -> &V {
        let mut index = 0;
        while rank >= self.chunks[index].len() {
            rank -= self.chunks[index].len();
            index += 1;
        }
        &self.chunks[index][rank]
    }

    fn size(&self) -> usize {
        let chunks = self.chunks.iter();
        self.chunks.allocated_size()
            + chunks
                .map(|chunk| chunk.allocated_size() + V::heap_size_of(chunk.iter()))
                .sum::<usize>()
    }

    /// [`Accumulator::evaluate_frames`]. The values of `last` are here already.
    fn evaluate_frames(
        &mut self,
        percentiles: &Percentiles,
        data_type: &DataType,
        values: &[ArrayRef],
        last: &Range<usize>,
        frames: &[Range<usize>],
    ) -> Result<ArrayRef> {
        let values = V::from_input(&values[0], data_type)?;
        let nulls = values.nulls().filter(|nulls| nulls.null_count() > 0);
        let is_valid = |row| nulls.is_none_or(|nulls| nulls.is_valid(row));
        let values = value_array::<V>(&values)?;
        let mut results = Vec::with_capacity(frames.len() * percentiles.as_slice().len());
        let mut has_values = Vec::with_capacity(frames.len());
        walk_frames(
            self,
            last,
            frames,
            Self::clear,
            |sorted, row| {
                if is_valid(row) {
                    sorted.insert(V::get(values, row));
                }
                Ok(())
            },
            |sorted, row| {
                if is_valid(row) {
                    sorted.remove(&V::get(values, row))?;
                }
                Ok(())
            },
            |sorted| {
                has_values.push(sorted.len > 0);
                results.extend(percentiles.as_slice().iter().map(|&percentile| {
                    (sorted.len > 0).then(|| V::at(sorted.len, |rank| sorted.at(rank), percentile))
                }));
                Ok(())
            },
        )?;
        percentiles.results(results, has_values.into_iter(), data_type)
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

/// The exact percentiles of the values of one group. The state is the list of the values, whose
/// items are in a [`PercentileValue::Array`].
#[derive(Debug)]
struct PercentileAccumulator<V> {
    values: Vec<V>,
    /// Memory held by the values outside of `values`.
    heap_size: usize,
    percentiles: Percentiles,
    /// The type of the result, or of its items for many percentiles.
    data_type: DataType,
    /// Whether equal values count once.
    distinct: bool,
    /// The values in a window frame, which go here instead of to `values`.
    frame: SortedValues<V>,
}

impl<V: PercentileValue> PercentileAccumulator<V> {
    fn new(percentiles: Percentiles, data_type: DataType) -> Self {
        Self {
            values: vec![],
            heap_size: 0,
            percentiles,
            data_type,
            distinct: false,
            frame: SortedValues::default(),
        }
    }

    fn with_distinct(mut self, distinct: bool) -> Self {
        self.distinct = distinct;
        self
    }

    fn push(&mut self, value: V) {
        self.heap_size += value.heap_size();
        self.values.push(value);
    }
}

impl<V: PercentileValue> Accumulator for PercentileAccumulator<V> {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let Some(array) = values.first() else {
            return Ok(());
        };
        let data_type = self.data_type.clone();
        for_each_input(array, &data_type, |value| self.push(value))
    }

    fn evaluate_frames(
        &mut self,
        values: &[ArrayRef],
        last: &Range<usize>,
        frames: &[Range<usize>],
    ) -> Result<Option<ArrayRef>> {
        if self.distinct {
            return Ok(None);
        }
        self.frame
            .evaluate_frames(&self.percentiles, &self.data_type, values, last, frames)
            .map(Some)
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        evaluate_one(
            &mut self.values,
            &self.percentiles,
            self.distinct,
            &self.data_type,
        )
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self)
            + self.values.allocated_size()
            + self.heap_size
            + self.percentiles.heap_size()
            + self.frame.size()
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        self.heap_size = 0;
        state_one(std::mem::take(&mut self.values))
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        for_each_state(states, |_, value| self.push(value))
    }
}

/// The exact percentiles of the values in a window frame that both ends of may move. The state is
/// that of a [`PercentileAccumulator`].
#[derive(Debug)]
struct SlidingPercentileAccumulator<V> {
    values: ValueCounts<V>,
    percentiles: Percentiles,
    /// The type of the result, or of its items for many percentiles.
    data_type: DataType,
    /// Whether equal values count once.
    distinct: bool,
    /// The values in a frame, which go here instead of to `values` when it is given as rows.
    frame: SortedValues<V>,
}

impl<V: PercentileValue> SlidingPercentileAccumulator<V> {
    fn new(percentiles: Percentiles, data_type: DataType) -> Self {
        Self {
            values: ValueCounts {
                counts: HashMap::new(),
                total: 0,
            },
            percentiles,
            data_type,
            distinct: false,
            frame: SortedValues::default(),
        }
    }

    fn with_distinct(mut self, distinct: bool) -> Self {
        self.distinct = distinct;
        self
    }

    fn values(&self) -> Vec<V> {
        let mut values = Vec::with_capacity(self.values.total);
        for (value, &count) in &self.values.counts {
            values.extend(std::iter::repeat_n(value.clone(), count));
        }
        values
    }
}

impl<V: PercentileValue> Accumulator for SlidingPercentileAccumulator<V> {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let Some(array) = values.first() else {
            return Ok(());
        };
        for_each_input(array, &self.data_type, |value| self.values.add(value))
    }

    fn evaluate_frames(
        &mut self,
        values: &[ArrayRef],
        last: &Range<usize>,
        frames: &[Range<usize>],
    ) -> Result<Option<ArrayRef>> {
        if self.distinct {
            return Ok(None);
        }
        self.frame
            .evaluate_frames(&self.percentiles, &self.data_type, values, last, frames)
            .map(Some)
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        evaluate_one(
            &mut self.values(),
            &self.percentiles,
            self.distinct,
            &self.data_type,
        )
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self)
            + self.values.counts.capacity() * std::mem::size_of::<(V, usize)>()
            + V::heap_size_of(self.values.counts.keys())
            + self.percentiles.heap_size()
            + self.frame.size()
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        state_one(self.values())
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        for_each_state(states, |_, value| self.values.add(value))
    }

    fn retract_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let Some(array) = values.first() else {
            return Ok(());
        };
        for_each_input(array, &self.data_type, |value| self.values.remove(value))
    }

    fn supports_retract_batch(&self) -> bool {
        true
    }
}

/// The exact percentiles of the values of many groups. The values of all groups are in one
/// vector in the order they came, each with its group, so that a value costs no more memory or
/// time where there are many small groups than where there is one. They are moved into the order
/// of their groups only to be emitted.
#[derive(Debug)]
struct PercentileGroupsAccumulator<V> {
    values: Vec<V>,
    /// The group of each value.
    groups: Vec<u32>,
    num_groups: usize,
    /// Memory held by the values outside of `values`.
    heap_size: usize,
    percentiles: Percentiles,
    /// The type of the result, or of its items for many percentiles.
    data_type: DataType,
    /// Whether equal values count once.
    distinct: bool,
}

impl<V: PercentileValue> PercentileGroupsAccumulator<V> {
    fn new(percentiles: Percentiles, data_type: DataType) -> Self {
        Self {
            values: vec![],
            groups: vec![],
            num_groups: 0,
            heap_size: 0,
            percentiles,
            data_type,
            distinct: false,
        }
    }

    fn with_distinct(mut self, distinct: bool) -> Self {
        self.distinct = distinct;
        self
    }

    fn set_num_groups(&mut self, num_groups: usize) -> Result<()> {
        if u32::try_from(num_groups).is_err() {
            return Err(DataFusionError::Execution(format!(
                "percentile() cannot aggregate {num_groups} groups at once"
            )));
        }
        self.num_groups = num_groups;
        Ok(())
    }

    fn push(&mut self, group: usize, value: V) {
        self.heap_size += value.heap_size();
        self.groups.push(group as u32);
        self.values.push(value);
    }

    /// Removes the groups to emit, and returns how many values each has and the values, those of
    /// the first group first.
    fn take_groups(&mut self, emit_to: EmitTo) -> (Vec<usize>, Vec<V>) {
        let mut lengths = vec![0_usize; self.num_groups];
        for &group in &self.groups {
            lengths[group as usize] += 1;
        }
        let mut values = std::mem::take(&mut self.values);
        let groups = std::mem::take(&mut self.groups);
        if !groups.is_sorted() {
            let mut next = 0;
            let mut positions = Vec::with_capacity(lengths.len());
            for length in &lengths {
                positions.push(next);
                next += length;
            }
            let mut ordered = vec![V::default(); values.len()];
            for (value, group) in values.into_iter().zip(groups) {
                let position = &mut positions[group as usize];
                ordered[*position] = value;
                *position += 1;
            }
            values = ordered;
        }
        self.heap_size = 0;
        self.num_groups = 0;
        if let EmitTo::First(emitted) = emit_to
            && emitted < lengths.len()
        {
            let kept = lengths.split_off(emitted);
            self.num_groups = kept.len();
            self.values = values.split_off(lengths.iter().sum());
            self.heap_size = V::heap_size_of(self.values.iter());
            self.groups = kept
                .into_iter()
                .enumerate()
                .flat_map(|(group, length)| std::iter::repeat_n(group as u32, length))
                .collect();
        }
        (lengths, values)
    }
}

impl<V: PercentileValue> GroupsAccumulator for PercentileGroupsAccumulator<V> {
    fn update_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        opt_filter: Option<&BooleanArray>,
        total_num_groups: usize,
    ) -> Result<()> {
        self.set_num_groups(total_num_groups)?;
        let array = V::from_input(&values[0], &self.data_type)?;
        let nulls = filtered_null_mask(opt_filter, &array);
        for_each_value(value_array::<V>(&array)?, nulls.as_ref(), |row, value| {
            self.push(group_indices[row], value)
        });
        Ok(())
    }

    fn merge_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        total_num_groups: usize,
    ) -> Result<()> {
        self.set_num_groups(total_num_groups)?;
        for_each_state(values, |row, value| self.push(group_indices[row], value))
    }

    fn evaluate(&mut self, emit_to: EmitTo) -> Result<ArrayRef> {
        let (lengths, mut values) = self.take_groups(emit_to);
        let percentiles = self.percentiles.as_slice();
        let mut results = Vec::with_capacity(lengths.len() * percentiles.len());
        let mut ranks = vec![];
        let mut rest = values.as_mut_slice();
        for &length in &lengths {
            let (group, after) = rest.split_at_mut(length);
            push_percentiles(group, percentiles, self.distinct, &mut ranks, &mut results);
            rest = after;
        }
        let has_values = lengths.iter().map(|&length| length > 0);
        self.percentiles
            .results(results, has_values, &self.data_type)
    }

    fn state(&mut self, emit_to: EmitTo) -> Result<Vec<ArrayRef>> {
        let (lengths, values) = self.take_groups(emit_to);
        let items = V::to_state(values);
        Ok(vec![Arc::new(ListArray::try_new(
            list_item(items.data_type().clone()),
            list_offsets(lengths.into_iter())?,
            items,
            None,
        )?)])
    }

    fn convert_to_state(
        &self,
        values: &[ArrayRef],
        opt_filter: Option<&BooleanArray>,
    ) -> Result<Vec<ArrayRef>> {
        let items = V::from_input(&values[0], &self.data_type)?;
        // A row without a value is a null list, which the merge skips.
        let nulls = filtered_null_mask(opt_filter, &items);
        Ok(vec![Arc::new(ListArray::try_new(
            list_item(items.data_type().clone()),
            list_offsets(std::iter::repeat_n(1, items.len()))?,
            items,
            nulls,
        )?)])
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self)
            + self.values.allocated_size()
            + self.groups.allocated_size()
            + self.heap_size
            + self.percentiles.heap_size()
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
        DictionaryArray, DurationSecondArray, Float64Array, Int32Array, IntervalDayTimeArray,
        IntervalMonthDayNanoArray, LargeStringArray, StringViewArray,
    };
    use datafusion::arrow::datatypes::{Float64Type, Int32Type};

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

    /// Frames of many rows at once against a new accumulator for each
    #[test]
    fn evaluates_frames_like_each_on_its_own() -> Result<()> {
        fn check<V: PercentileValue>(values: ArrayRef, percentiles: &[f64]) -> Result<()> {
            let rows = values.len();
            let data_type = result_type(values.data_type());
            let percentiles = || match percentiles {
                [percentile] => Percentiles::One(*percentile),
                percentiles => Percentiles::Many(percentiles.to_vec()),
            };
            let frame_of: [&dyn Fn(usize) -> Range<usize>; 4] = [
                &|row| 0..row + 1,
                &|row| row.saturating_sub(6)..row + 1,
                &|row| row.saturating_sub(1500)..rows.min(row + 900),
                // Two partitions
                &|row| if row < 700 { row..700 } else { 700..row + 1 },
            ];
            for (number, frame_of) in frame_of.into_iter().enumerate() {
                let mut accumulator: Box<dyn Accumulator> = if number == 0 {
                    Box::new(PercentileAccumulator::<V>::new(
                        percentiles(),
                        data_type.clone(),
                    ))
                } else {
                    Box::new(SlidingPercentileAccumulator::<V>::new(
                        percentiles(),
                        data_type.clone(),
                    ))
                };
                let mut last = 0..0;
                for first in (0..rows).step_by(999) {
                    let frames: Vec<_> = (first..rows.min(first + 999)).map(frame_of).collect();
                    let arguments = [Arc::clone(&values)];
                    let results = accumulator.evaluate_frames(&arguments, &last, &frames)?;
                    let Some(results) = results else {
                        return internal_err!("no results");
                    };
                    for (row, frame) in frames.iter().enumerate().step_by(41) {
                        let mut expected =
                            PercentileAccumulator::<V>::new(percentiles(), data_type.clone());
                        expected.update_batch(&[values.slice(frame.start, frame.len())])?;
                        assert_eq!(
                            ScalarValue::try_from_array(&results, row)?,
                            expected.evaluate()?,
                            "frame {number} {frame:?}"
                        );
                    }
                    last = frames.last().cloned().unwrap_or_default();
                }
            }
            Ok(())
        }

        let value = |row: usize| (row * row * 7919 % 1009) as i32;
        let ints: ArrayRef = Arc::new(Int32Array::from_iter(
            (0..3500).map(|row| (row % 7 > 1).then(|| value(row))),
        ));
        let floats: ArrayRef = Arc::new(Float64Array::from_iter_values((0..2500).map(
            |row| match row % 11 {
                0 => f64::NAN,
                1 => -0.0,
                2 => 0.0,
                _ => value(row) as f64 / 8.0,
            },
        )));
        let strings: ArrayRef = Arc::new(StringArray::from_iter_values(
            (0..2500).map(|row| value(row).to_string()),
        ));
        check::<FloatBits>(ints, &[0.5])?;
        check::<FloatBits>(Arc::clone(&floats), &[0.0])?;
        check::<FloatBits>(floats, &[0.9, 0.1, 0.25])?;
        check::<String>(strings, &[0.3])
    }

    #[test]
    fn numeric_percentiles_interpolate_and_retract() -> Result<()> {
        let mut accumulator = SlidingPercentileAccumulator::<FloatBits>::new(
            Percentiles::Many(vec![0.0, 0.5, 1.0]),
            DataType::Float64,
        );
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
    fn distinct_values_count_once() -> Result<()> {
        let rows: ArrayRef = Arc::new(Int32Array::from(vec![
            Some(3),
            Some(1),
            Some(1),
            None,
            Some(1),
            Some(2),
        ]));
        let median = |distinct| {
            let mut one = numeric(Percentiles::One(0.5)).with_distinct(distinct);
            one.update_batch(&[Arc::clone(&rows)])?;
            // The other partition has the same values again.
            let states = one.state()?[0].to_array()?;
            one.merge_batch(&[Arc::clone(&states)])?;
            one.merge_batch(&[states])?;
            let mut groups = PercentileGroupsAccumulator::<FloatBits>::new(
                Percentiles::One(0.5),
                DataType::Float64,
            )
            .with_distinct(distinct);
            groups.update_batch(&[Arc::clone(&rows)], &[1; 6], None, 3)?;
            let groups = groups.evaluate(EmitTo::All)?;
            assert!(groups.is_null(0) && groups.is_null(2));
            let one = one.evaluate()?;
            assert_eq!(ScalarValue::try_from_array(&groups, 1)?, one);
            Ok::<_, DataFusionError>(one)
        };
        assert_eq!(median(false)?, ScalarValue::Float64(Some(1.0)));
        assert_eq!(median(true)?, ScalarValue::Float64(Some(2.0)));

        let mut floats = numeric(Percentiles::Many(vec![0.0, 0.5, 1.0])).with_distinct(true);
        let rows: ArrayRef = Arc::new(Float64Array::from(vec![
            -0.0,
            f64::NAN,
            0.0,
            7.0,
            -f64::NAN,
        ]));
        floats.update_batch(&[rows])?;
        let ScalarValue::List(result) = floats.evaluate()? else {
            return Err(DataFusionError::Internal("not a list".to_string()));
        };
        let result = result
            .values()
            .as_primitive::<Float64Type>()
            .values()
            .to_vec();
        assert_eq!(result[..2], [0.0, 7.0]);
        assert!(result[0].is_sign_positive() && result[2].is_nan());
        Ok(())
    }

    #[test]
    fn percentiles_of_dictionaries_are_those_of_their_values() -> Result<()> {
        let dictionary =
            |values: DataType| DataType::Dictionary(Box::new(DataType::Int32), Box::new(values));
        let function = PercentileFunction::new();
        for (values, expected) in [
            (DataType::Utf8, DataType::Utf8),
            (DataType::Utf8View, DataType::Utf8View),
            (DataType::Int64, DataType::Float64),
        ] {
            let types = [dictionary(values), DataType::Float64];
            assert_eq!(function.return_type(&types)?, expected);
        }
        let rows: DictionaryArray<Int32Type> = vec!["b", "a", "b", "c"].into_iter().collect();
        let mut accumulator =
            PercentileAccumulator::<String>::new(Percentiles::One(1.0), DataType::Utf8);
        accumulator.update_batch(&[Arc::new(rows)])?;
        assert_eq!(
            accumulator.evaluate()?,
            ScalarValue::Utf8(Some("c".to_string()))
        );

        let seconds = DataType::Duration(TimeUnit::Second);
        let values = Arc::new(DurationSecondArray::from(vec![4, 2]));
        let keys = Int32Array::from(vec![Some(0), None, Some(1)]);
        let rows: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::try_new(keys, values)?);
        let mut accumulator = PercentileAccumulator::<i64>::new(Percentiles::One(0.5), seconds);
        accumulator.update_batch(&[rows])?;
        assert_eq!(
            accumulator.evaluate()?,
            ScalarValue::DurationSecond(Some(3))
        );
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

    /// The percentiles of `values` by sorting them.
    fn by_sorting<V: PercentileValue>(
        mut values: Vec<V>,
        percentiles: &Percentiles,
        data_type: &DataType,
    ) -> Result<ScalarValue> {
        values.sort_by(V::compare);
        let results = percentiles
            .as_slice()
            .iter()
            .map(|&percentile| {
                (!values.is_empty()).then(|| V::at(values.len(), |rank| &values[rank], percentile))
            })
            .collect();
        let has_values = std::iter::once(!values.is_empty());
        ScalarValue::try_from_array(&percentiles.results(results, has_values, data_type)?, 0)
    }

    /// Splits `rows` with their groups and a filter over partial accumulators, some of which emit
    /// a prefix of their groups early or pass rows on as states, merges the states, and compares
    /// each group with the percentiles that sorting gives.
    fn check_groups<V: PercentileValue>(
        rows: &ArrayRef,
        data_type: &DataType,
        percentiles: impl Fn() -> Percentiles,
    ) -> Result<()> {
        const GROUPS: usize = 23;
        let group = |row: usize| (row * 7919 + row / 3) % (GROUPS - 1);
        let keep = |row: usize| match row % 13 {
            0 => None,
            other => Some(other != 5),
        };
        let mut expected = vec![vec![]; GROUPS];
        let values = V::from_input(rows, data_type)?;
        for_each_value::<V>(value_array::<V>(&values)?, values.nulls(), |row, value| {
            if keep(row) == Some(true) {
                expected[group(row)].push(value);
            }
        });

        let new = || PercentileGroupsAccumulator::<V>::new(percentiles(), data_type.clone());
        let mut merged = new();
        let mut one = PercentileAccumulator::<V>::new(percentiles(), data_type.clone());
        let part = rows.len() / 4;
        for (index, start) in (0..rows.len()).step_by(part).enumerate() {
            let length = part.min(rows.len() - start);
            let batch = rows.slice(start, length);
            let groups = (start..start + length).map(group).collect::<Vec<_>>();
            let filter = BooleanArray::from_iter((start..start + length).map(keep));
            if index == 0 {
                let states = new().convert_to_state(&[batch], Some(&filter))?;
                merged.merge_batch(&states, &groups, GROUPS)?;
                continue;
            }
            let mut partial = new();
            partial.update_batch(&[batch], &groups, Some(&filter), GROUPS)?;
            let mut first = 0;
            if index == 1 {
                first = 9;
                let states = partial.state(EmitTo::First(first))?;
                merged.merge_batch(&states, &(0..first).collect::<Vec<_>>(), GROUPS)?;
            }
            let states = partial.state(EmitTo::All)?;
            assert_eq!(partial.num_groups, 0);
            assert_eq!(partial.heap_size, 0);
            merged.merge_batch(&states, &(first..GROUPS).collect::<Vec<_>>(), GROUPS)?;
            one.merge_batch(&states)?;
        }
        assert_eq!(merged.heap_size, V::heap_size_of(merged.values.iter()));

        let first = merged.evaluate(EmitTo::First(4))?;
        assert_eq!(merged.num_groups, GROUPS - 4);
        assert_eq!(merged.heap_size, V::heap_size_of(merged.values.iter()));
        let rest = merged.evaluate(EmitTo::All)?;
        let result = arrow::compute::concat(&[&first, &rest])?;
        assert_eq!(result.len(), GROUPS);
        for (group, values) in expected.into_iter().enumerate() {
            assert_eq!(
                ScalarValue::try_from_array(&result, group)?,
                by_sorting(values, &percentiles(), data_type)?,
                "group {group} of {data_type}"
            );
        }
        let values = one.values.clone();
        assert_eq!(
            one.evaluate()?,
            by_sorting(values, &percentiles(), data_type)?
        );
        Ok(())
    }

    #[test]
    fn grouped_percentiles_are_those_of_sorted_values() -> Result<()> {
        const ROWS: usize = 1000;
        // Repeated values in a scrambled order, with NULLs.
        let number = |row: usize| (row % 11 != 3).then_some((row * 7907 % 211) as i64 - 100);
        let floats: ArrayRef = Arc::new(Float64Array::from_iter((0..ROWS).map(|row| {
            number(row).map(|v| match v {
                -100 => f64::NAN,
                -99 => -f64::NAN,
                -98 => -0.0,
                -97 => 0.0,
                -96 => f64::NEG_INFINITY,
                v => v as f64 / 7.0,
            })
        })));
        let strings: ArrayRef = Arc::new(StringViewArray::from_iter(
            (0..ROWS).map(|row| number(row).map(|v| format!("value {v}"))),
        ));
        let durations: ArrayRef = Arc::new(DurationSecondArray::from_iter((0..ROWS).map(number)));
        let dense = (0..=100).map(|p| p as f64 / 100.0).collect::<Vec<_>>();
        for percentiles in [
            vec![],
            vec![0.5],
            vec![0.9, 0.1, 0.5, 0.5],
            vec![0.0, 1.0],
            dense,
        ] {
            let many = || Percentiles::Many(percentiles.clone());
            check_groups::<FloatBits>(&floats, &DataType::Float64, many)?;
            check_groups::<String>(&strings, &DataType::Utf8View, many)?;
            check_groups::<i64>(&durations, &DataType::Duration(TimeUnit::Second), many)?;
        }
        for percentile in [0.0, 0.37, 0.5, 1.0] {
            let one = || Percentiles::One(percentile);
            check_groups::<FloatBits>(&floats, &DataType::Float64, one)?;
            check_groups::<String>(&strings, &DataType::Utf8View, one)?;
            check_groups::<i64>(&durations, &DataType::Duration(TimeUnit::Second), one)?;
        }
        Ok(())
    }
}
