use std::fmt::Debug;
use std::marker::PhantomData;
use std::mem::size_of_val;
use std::ops::Range;
use std::sync::{Arc, LazyLock};

use datafusion::arrow::array::{
    Array, ArrayRef, ArrowNativeTypeOp, AsArray, BooleanArray, PrimitiveArray,
};
use datafusion::arrow::compute::DecimalCast;
use datafusion::arrow::datatypes::{
    ArrowNativeType, ArrowPrimitiveType, DECIMAL128_MAX_PRECISION, DECIMAL128_MAX_SCALE, DataType,
    Decimal32Type, Decimal64Type, Decimal128Type, Decimal256Type, DecimalType, FieldRef,
    UInt64Type,
};
use datafusion::functions_aggregate::average::Avg;
use datafusion_common::{Result, ScalarValue, exec_datafusion_err, exec_err, internal_err};
use datafusion_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion_expr::utils::AggregateOrderSensitivity;
use datafusion_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, Documentation, EmitTo, GroupsAccumulator,
    ReversedUDAF, Signature,
};
use datafusion_functions_aggregate_common::running::running_primitive;
use datafusion_functions_aggregate_common::sliding::slide;

pub fn spark_avg_udaf() -> Arc<AggregateUDF> {
    static AVG: LazyLock<Arc<AggregateUDF>> = LazyLock::new(|| {
        Arc::new(AggregateUDF::from(SparkAvg::new()).with_reuse_registration("lakeserve.spark_avg"))
    });
    Arc::clone(&AVG)
}

/// Spark's `avg`: DataFusion's [`Avg`] with decimal averages rounded half away from zero (Spark's
/// `ROUND_HALF_UP`), where DataFusion truncates, and the average of a `Decimal128` bounded at
/// Spark's precision of 38, where DataFusion widens it to a `Decimal256`.
///
/// Decimal accumulators wrap upstream's and replace only the final division, so their state stays
/// upstream's.
#[derive(Debug, Default, PartialEq, Eq, Hash)]
pub struct SparkAvg {
    inner: Avg,
}

impl SparkAvg {
    pub fn new() -> Self {
        Self::default()
    }

    /// The type upstream accumulates the sum of a decimal input in.
    fn sum_type(&self, args: &AccumulatorArgs) -> Result<DataType> {
        let fields = self.inner.state_fields(StateFieldsArgs {
            name: args.name,
            input_fields: args.expr_fields,
            return_field: Arc::clone(&args.return_field),
            ordering_fields: &[],
            is_distinct: false,
        })?;
        match fields.as_slice() {
            [_count, sum] => Ok(sum.data_type().clone()),
            _ => internal_err!("avg state has {} fields, expected 2", fields.len()),
        }
    }
}

/// Evaluates `$body` with the type names `$i`, `$s` and `$o` bound to the decimal input type, the
/// type that upstream accumulates its sum in and the output type: the combinations upstream's
/// `avg` accepts.
macro_rules! with_decimal_types {
    ($input:expr, $sum:expr, $output:expr, |$i:ident, $s:ident, $o:ident| $body:expr) => {
        match ($input, $sum, $output) {
            (DataType::Decimal32(..), DataType::Decimal64(..), DataType::Decimal32(..)) => {
                type $i = Decimal32Type;
                type $s = Decimal64Type;
                type $o = Decimal32Type;
                $body
            }
            (DataType::Decimal32(..), DataType::Decimal128(..), DataType::Decimal64(..)) => {
                type $i = Decimal32Type;
                type $s = Decimal128Type;
                type $o = Decimal64Type;
                $body
            }
            (DataType::Decimal64(..), DataType::Decimal64(..), DataType::Decimal64(..)) => {
                type $i = Decimal64Type;
                type $s = Decimal64Type;
                type $o = Decimal64Type;
                $body
            }
            (DataType::Decimal64(..), DataType::Decimal128(..), DataType::Decimal64(..)) => {
                type $i = Decimal64Type;
                type $s = Decimal128Type;
                type $o = Decimal64Type;
                $body
            }
            (DataType::Decimal64(..), DataType::Decimal128(..), DataType::Decimal128(..)) => {
                type $i = Decimal64Type;
                type $s = Decimal128Type;
                type $o = Decimal128Type;
                $body
            }
            (DataType::Decimal128(..), DataType::Decimal128(..), DataType::Decimal128(..)) => {
                type $i = Decimal128Type;
                type $s = Decimal128Type;
                type $o = Decimal128Type;
                $body
            }
            (DataType::Decimal128(..), DataType::Decimal256(..), DataType::Decimal128(..)) => {
                type $i = Decimal128Type;
                type $s = Decimal256Type;
                type $o = Decimal128Type;
                $body
            }
            (DataType::Decimal128(..), DataType::Decimal256(..), DataType::Decimal256(..)) => {
                type $i = Decimal128Type;
                type $s = Decimal256Type;
                type $o = Decimal256Type;
                $body
            }
            (DataType::Decimal256(..), DataType::Decimal256(..), DataType::Decimal256(..)) => {
                type $i = Decimal256Type;
                type $s = Decimal256Type;
                type $o = Decimal256Type;
                $body
            }
            (input, sum, output) => {
                internal_err!("avg cannot accumulate {input} as {sum} and return {output}")
            }
        }
    };
}

impl AggregateUDFImpl for SparkAvg {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn aliases(&self) -> &[String] {
        self.inner.aliases()
    }

    fn signature(&self) -> &Signature {
        self.inner.signature()
    }

    fn order_sensitivity(&self) -> AggregateOrderSensitivity {
        self.inner.order_sensitivity()
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        match arg_types {
            // Spark's `decimal(p + 4, s + 4)`, bounded at 38 digits (`DecimalType.bounded`).
            [DataType::Decimal128(precision, scale)] => Ok(DataType::Decimal128(
                DECIMAL128_MAX_PRECISION.min(precision + 4),
                DECIMAL128_MAX_SCALE.min(scale + 4),
            )),
            _ => self.inner.return_type(arg_types),
        }
    }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let return_type = args.return_type().clone();
        if !return_type.is_decimal() {
            return self.inner.accumulator(args);
        }
        let input_type = args.expr_fields[0].data_type().clone();
        let sum_type = self.sum_type(&args)?;
        let distinct = args.is_distinct;
        let inner = self.inner.accumulator(args)?;
        with_decimal_types!(&input_type, &sum_type, &return_type, |I, S, O| {
            rounded_accumulator::<I, S, O>(inner, distinct, &sum_type, return_type)
        })
    }

    fn create_sliding_accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        if args.return_type().is_decimal() {
            self.accumulator(args)
        } else {
            self.inner.create_sliding_accumulator(args)
        }
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        self.inner.state_fields(args)
    }

    fn groups_accumulator_supported(&self, args: AccumulatorArgs) -> bool {
        self.inner.groups_accumulator_supported(args)
    }

    fn create_groups_accumulator(
        &self,
        args: AccumulatorArgs,
    ) -> Result<Box<dyn GroupsAccumulator>> {
        let return_type = args.return_type().clone();
        if !return_type.is_decimal() {
            return self.inner.create_groups_accumulator(args);
        }
        let input_type = args.expr_fields[0].data_type().clone();
        let sum_type = self.sum_type(&args)?;
        let inner = self.inner.create_groups_accumulator(args)?;
        with_decimal_types!(&input_type, &sum_type, &return_type, |_I, S, O| {
            rounded_groups_accumulator::<S, O>(inner, &sum_type, return_type)
        })
    }

    fn reverse_expr(&self) -> ReversedUDAF {
        self.inner.reverse_expr()
    }

    fn documentation(&self) -> Option<&Documentation> {
        self.inner.documentation()
    }
}

/// Divides decimal sums by counts at the output scale, rounding half away from zero.
#[derive(Debug)]
struct DecimalAverage<S: DecimalType> {
    /// The factor that brings a sum to the output scale.
    scale_up: S::Native,
    precision: u8,
    scale: i8,
}

impl<S: DecimalType> DecimalAverage<S>
where
    S::Native: DecimalCast,
{
    fn try_new(sum_type: &DataType, return_type: &DataType) -> Result<Self> {
        let (DataType::Decimal32(_, sum_scale)
        | DataType::Decimal64(_, sum_scale)
        | DataType::Decimal128(_, sum_scale)
        | DataType::Decimal256(_, sum_scale)) = sum_type
        else {
            return internal_err!("avg sum type {sum_type} is not a decimal");
        };
        let (DataType::Decimal32(precision, scale)
        | DataType::Decimal64(precision, scale)
        | DataType::Decimal128(precision, scale)
        | DataType::Decimal256(precision, scale)) = return_type
        else {
            return internal_err!("avg return type {return_type} is not a decimal");
        };
        let ten = S::Native::usize_as(10);
        let sum_mul = ten.pow_wrapping(*sum_scale as u32);
        let target_mul = ten.pow_wrapping(*scale as u32);
        if target_mul < sum_mul {
            return exec_err!("Arithmetic Overflow in AvgAccumulator");
        }
        Ok(Self {
            scale_up: target_mul.div_wrapping(sum_mul),
            precision: *precision,
            scale: *scale,
        })
    }

    /// The average of `count` values that add up to `sum`, in the output type `O`.
    fn average<O: DecimalType>(&self, sum: S::Native, count: u64) -> Result<O::Native>
    where
        O::Native: DecimalCast,
    {
        let Some(count) = usize::try_from(count).ok().and_then(S::Native::from_usize) else {
            return exec_err!(
                "Arithmetic overflow in avg: the count {count} cannot be represented in the sum type"
            );
        };
        let Ok(value) = sum.mul_checked(self.scale_up) else {
            return exec_err!("Arithmetic Overflow in AvgAccumulator");
        };
        let quotient = value.div_wrapping(count);
        let remainder = value.mod_wrapping(count);
        let twice = remainder.add_wrapping(remainder);
        let rounded = if value.is_ge(S::Native::ZERO) {
            if twice.is_ge(count) {
                quotient.add_wrapping(S::Native::ONE)
            } else {
                quotient
            }
        } else if twice.neg_wrapping().is_ge(count) {
            quotient.sub_wrapping(S::Native::ONE)
        } else {
            quotient
        };
        if S::validate_decimal_precision(rounded, self.precision, self.scale).is_err() {
            return exec_err!("Arithmetic Overflow in AvgAccumulator");
        }
        // The output precision bounds the average, so it fits the output's native type.
        O::Native::from_decimal(rounded).ok_or_else(|| {
            exec_datafusion_err!(
                "Arithmetic overflow in avg: the computed average does not fit the output type"
            )
        })
    }
}

/// Reads the sum and the count of the averaged values from an upstream accumulator's state.
type ReadState<S> = fn(&[ScalarValue]) -> Result<(Option<<S as ArrowPrimitiveType>::Native>, u64)>;

/// [`running_averages`] of one input type.
type RunningAverages<S, O> = fn(
    &DecimalAverage<S>,
    &ArrayRef,
    &[usize],
    Option<(<S as ArrowPrimitiveType>::Native, u64)>,
) -> Result<PrimitiveArray<O>>;

/// [`sliding_averages`] of one input type.
type SlidingAverages<S, O> = fn(
    &DecimalAverage<S>,
    &ArrayRef,
    &Range<usize>,
    &[Range<usize>],
    (<S as ArrowPrimitiveType>::Native, u64),
) -> Result<PrimitiveArray<O>>;

/// The state of `avg`: the count, then the sum.
fn sum_and_count<S: DecimalType>(state: &[ScalarValue]) -> Result<(Option<S::Native>, u64)>
where
    S::Native: DecimalCast,
{
    let [ScalarValue::UInt64(count), sum] = state else {
        return internal_err!("unexpected avg state: {state:?}");
    };
    let sum = match sum {
        ScalarValue::Decimal32(sum, ..) => sum.and_then(S::Native::from_decimal),
        ScalarValue::Decimal64(sum, ..) => sum.and_then(S::Native::from_decimal),
        ScalarValue::Decimal128(sum, ..) => sum.and_then(S::Native::from_decimal),
        ScalarValue::Decimal256(sum, ..) => sum.and_then(S::Native::from_decimal),
        sum => return internal_err!("unexpected avg sum: {sum:?}"),
    };
    Ok((sum, count.unwrap_or_default()))
}

/// The state of `avg(DISTINCT)`: the list of distinct input values, summed in `S`.
fn distinct_sum_and_count<I, S>(state: &[ScalarValue]) -> Result<(Option<S::Native>, u64)>
where
    I: DecimalType,
    S: DecimalType,
    I::Native: Into<S::Native>,
{
    let [ScalarValue::List(values)] = state else {
        return internal_err!("unexpected avg(DISTINCT) state: {state:?}");
    };
    let values = values.value(0);
    let values = values.as_primitive::<I>();
    let sum = values.values().iter().fold(S::Native::ZERO, |sum, value| {
        sum.add_wrapping((*value).into())
    });
    Ok((Some(sum), values.len() as u64))
}

fn rounded_accumulator<I, S, O>(
    inner: Box<dyn Accumulator>,
    distinct: bool,
    sum_type: &DataType,
    return_type: DataType,
) -> Result<Box<dyn Accumulator>>
where
    I: DecimalType,
    S: DecimalType + Debug,
    O: DecimalType + Debug,
    I::Native: Into<S::Native>,
    S::Native: DecimalCast,
    O::Native: DecimalCast,
{
    let read_state: ReadState<S> = if distinct {
        distinct_sum_and_count::<I, S>
    } else {
        sum_and_count::<S>
    };
    Ok(Box::new(RoundedAvgAccumulator::<S, O> {
        inner,
        read_state,
        running: running_averages::<I, S, O>,
        sliding: sliding_averages::<I, S, O>,
        average: DecimalAverage::try_new(sum_type, &return_type)?,
        return_type,
        _output: PhantomData,
    }))
}

/// The averages of the values up to each row, see [`Accumulator::update_running`]. `state` is the
/// sum and the count before the first row.
fn running_averages<I, S, O>(
    average: &DecimalAverage<S>,
    values: &ArrayRef,
    starts: &[usize],
    mut state: Option<(S::Native, u64)>,
) -> Result<PrimitiveArray<O>>
where
    I: DecimalType,
    S: DecimalType,
    O: DecimalType,
    I::Native: Into<S::Native>,
    S::Native: DecimalCast,
    O::Native: DecimalCast,
{
    running_primitive::<I, O, _>(
        values.as_primitive(),
        starts,
        &mut state,
        |value| Ok((value.into(), 1)),
        |(sum, count), value| Ok((sum.add_wrapping(value.into()), count + 1)),
        |(sum, count)| average.average::<O>(sum, count),
    )
}

/// The averages of the values in each of `frames`, see [`Accumulator::update_sliding`]. `state` is
/// the sum and the count of the rows `held`.
fn sliding_averages<I, S, O>(
    average: &DecimalAverage<S>,
    values: &ArrayRef,
    held: &Range<usize>,
    frames: &[Range<usize>],
    mut state: (S::Native, u64),
) -> Result<PrimitiveArray<O>>
where
    I: DecimalType,
    S: DecimalType,
    O: DecimalType,
    I::Native: Into<S::Native>,
    S::Native: DecimalCast,
    O::Native: DecimalCast,
{
    let values = values.as_primitive::<I>();
    slide::<O, _>(
        values.nulls(),
        held,
        frames,
        &mut state,
        |state| *state = (S::Native::ZERO, 0),
        |(sum, count), row| {
            *sum = sum.add_wrapping(values.value(row).into());
            *count += 1;
        },
        |(sum, count), row| {
            *sum = sum.sub_wrapping(values.value(row).into());
            *count -= 1;
        },
        |(sum, count), _| {
            (*count > 0)
                .then(|| average.average::<O>(*sum, *count))
                .transpose()
        },
    )
}

fn rounded_groups_accumulator<S, O>(
    inner: Box<dyn GroupsAccumulator>,
    sum_type: &DataType,
    return_type: DataType,
) -> Result<Box<dyn GroupsAccumulator>>
where
    S: DecimalType,
    O: DecimalType,
    S::Native: DecimalCast,
    O::Native: DecimalCast,
{
    Ok(Box::new(RoundedAvgGroupsAccumulator::<S, O> {
        inner,
        average: DecimalAverage::try_new(sum_type, &return_type)?,
        return_type,
        _output: PhantomData,
    }))
}

/// An upstream decimal `avg` accumulator whose result is rounded.
#[derive(Debug)]
struct RoundedAvgAccumulator<S: DecimalType, O: DecimalType> {
    inner: Box<dyn Accumulator>,
    read_state: ReadState<S>,
    running: RunningAverages<S, O>,
    sliding: SlidingAverages<S, O>,
    average: DecimalAverage<S>,
    return_type: DataType,
    _output: PhantomData<O>,
}

impl<S, O> Accumulator for RoundedAvgAccumulator<S, O>
where
    S: DecimalType + Debug,
    O: DecimalType + Debug,
    S::Native: DecimalCast,
    O::Native: DecimalCast,
{
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        self.inner.update_batch(values)
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        let (sum, count) = (self.read_state)(&self.inner.state()?)?;
        let average = match sum {
            Some(sum) if count > 0 => Some(self.average.average::<O>(sum, count)?),
            _ => None,
        };
        ScalarValue::new_primitive::<O>(average, &self.return_type)
    }

    fn size(&self) -> usize {
        size_of_val(self) + self.inner.size()
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        self.inner.state()
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        self.inner.merge_batch(states)
    }

    fn retract_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        self.inner.retract_batch(values)
    }

    fn supports_retract_batch(&self) -> bool {
        self.inner.supports_retract_batch()
    }

    fn supports_running_update(&self) -> bool {
        self.inner.supports_running_update()
    }

    fn update_running(&mut self, values: &[ArrayRef], starts: &[usize]) -> Result<ArrayRef> {
        let (sum, count) = (self.read_state)(&self.inner.state()?)?;
        let state = sum.filter(|_| count > 0).map(|sum| (sum, count));
        let averages = (self.running)(&self.average, &values[0], starts, state)?;
        match starts.last() {
            None => self.inner.update_batch(values)?,
            // Only the rows after the last start are in the state.
            Some(start) => {
                let last = values[0].slice(*start, values[0].len() - start);
                self.inner.update_running(&[last], &[0])?;
            }
        }
        Ok(Arc::new(averages.with_data_type(self.return_type.clone())))
    }

    fn supports_sliding_update(&self) -> bool {
        self.inner.supports_sliding_update()
    }

    fn update_sliding(
        &mut self,
        values: &[ArrayRef],
        held: &Range<usize>,
        frames: &[Range<usize>],
    ) -> Result<ArrayRef> {
        let (sum, count) = (self.read_state)(&self.inner.state()?)?;
        let state = (sum.unwrap_or(S::Native::ZERO), count);
        let averages = (self.sliding)(&self.average, &values[0], held, frames, state)?;
        if let Some(last) = frames.last() {
            self.inner
                .update_sliding(values, held, std::slice::from_ref(last))?;
        }
        Ok(Arc::new(averages.with_data_type(self.return_type.clone())))
    }
}

/// An upstream decimal `avg` groups accumulator whose results are rounded.
struct RoundedAvgGroupsAccumulator<S: DecimalType, O: DecimalType> {
    inner: Box<dyn GroupsAccumulator>,
    average: DecimalAverage<S>,
    return_type: DataType,
    _output: PhantomData<O>,
}

impl<S, O> GroupsAccumulator for RoundedAvgGroupsAccumulator<S, O>
where
    S: DecimalType,
    O: DecimalType,
    S::Native: DecimalCast,
    O::Native: DecimalCast,
{
    fn update_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        opt_filter: Option<&BooleanArray>,
        total_num_groups: usize,
    ) -> Result<()> {
        self.inner
            .update_batch(values, group_indices, opt_filter, total_num_groups)
    }

    fn evaluate(&mut self, emit_to: EmitTo) -> Result<ArrayRef> {
        let state = self.inner.state(emit_to)?;
        let [counts, sums] = state.as_slice() else {
            return internal_err!("avg state has {} columns, expected 2", state.len());
        };
        let counts = counts.as_primitive::<UInt64Type>();
        let averages = sums
            .as_primitive::<S>()
            .iter()
            .zip(counts.values())
            .map(|(sum, count)| {
                sum.map(|sum| self.average.average::<O>(sum, *count))
                    .transpose()
            })
            .collect::<Result<PrimitiveArray<O>>>()?;
        Ok(Arc::new(averages.with_data_type(self.return_type.clone())))
    }

    fn state(&mut self, emit_to: EmitTo) -> Result<Vec<ArrayRef>> {
        self.inner.state(emit_to)
    }

    fn merge_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        total_num_groups: usize,
    ) -> Result<()> {
        self.inner
            .merge_batch(values, group_indices, total_num_groups)
    }

    fn convert_to_state(
        &self,
        values: &[ArrayRef],
        opt_filter: Option<&BooleanArray>,
    ) -> Result<Vec<ArrayRef>> {
        self.inner.convert_to_state(values, opt_filter)
    }

    fn size(&self) -> usize {
        self.inner.size()
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::Decimal128Array;
    use datafusion::arrow::compute::cast;
    use datafusion::arrow::datatypes::{Field, Schema};
    use datafusion::physical_expr::PhysicalExpr;
    use datafusion::physical_expr::expressions::Column;

    use super::*;

    /// `avg` of a `decimal(10, 2)` returns a `decimal(14, 6)`.
    const INPUT: DataType = DataType::Decimal128(10, 2);
    const OUTPUT: DataType = DataType::Decimal128(14, 6);

    fn decimals(values: &[i128]) -> ArrayRef {
        Arc::new(Decimal128Array::from(values.to_vec()).with_data_type(INPUT))
    }

    /// Calls `create` with the arguments of `avg` over one `decimal(10, 2)` column.
    fn with_args<T>(
        distinct: bool,
        create: impl FnOnce(AccumulatorArgs) -> Result<T>,
    ) -> Result<T> {
        with_input(&INPUT, distinct, create)
    }

    /// Calls `create` with the arguments of `avg` over one column of type `input`, returning the
    /// type that `avg` declares for it.
    fn with_input<T>(
        input: &DataType,
        distinct: bool,
        create: impl FnOnce(AccumulatorArgs) -> Result<T>,
    ) -> Result<T> {
        let output = SparkAvg::new().return_type(std::slice::from_ref(input))?;
        let field: FieldRef = Arc::new(Field::new("x", input.clone(), true));
        let schema = Schema::new(vec![Arc::clone(&field)]);
        let exprs: Vec<Arc<dyn PhysicalExpr>> = vec![Arc::new(Column::new("x", 0))];
        let fields = [field];
        create(AccumulatorArgs {
            return_field: Arc::new(Field::new("avg", output, true)),
            schema: &schema,
            ignore_nulls: false,
            order_bys: &[],
            is_reversed: false,
            name: "avg(x)",
            is_distinct: distinct,
            exprs: &exprs,
            expr_fields: &fields,
        })
    }

    fn average(distinct: bool, values: &[i128]) -> Result<ScalarValue> {
        let mut accumulator = with_args(distinct, |args| SparkAvg::new().accumulator(args))?;
        accumulator.update_batch(&[decimals(values)])?;
        accumulator.evaluate()
    }

    fn output(value: i128) -> ScalarValue {
        ScalarValue::Decimal128(Some(value), 14, 6)
    }

    fn outputs(values: &[i128]) -> ArrayRef {
        Arc::new(Decimal128Array::from(values.to_vec()).with_data_type(OUTPUT))
    }

    /// 0.01 and 31 zeros average 0.0003125, half way between two outputs.
    fn half_way(sign: i128) -> Vec<i128> {
        let mut values = vec![0; 32];
        values[0] = sign;
        values
    }

    #[test]
    fn decimal_averages_have_sparks_type() -> Result<()> {
        let avg = SparkAvg::new();
        assert_eq!(avg.return_type(&[INPUT])?, OUTPUT);
        // DataFusion 56 widens decimal(36, 2)'s average to a Decimal256(40, 6); Spark bounds it.
        let wide = [DataType::Decimal128(36, 2)];
        assert_eq!(avg.return_type(&wide)?, DataType::Decimal128(38, 6));
        let wide = [DataType::Decimal128(38, 36)];
        assert_eq!(avg.return_type(&wide)?, DataType::Decimal128(38, 38));
        Ok(())
    }

    /// The averages of 0.01, 0.02 and 0.02 (and of the distinct 0.01 and 0.02) over `input`, by
    /// the row, distinct and grouped accumulators.
    fn averages_of(input: &DataType) -> Result<(ScalarValue, ScalarValue, ArrayRef)> {
        let values = || {
            cast(
                &(Arc::new(Decimal128Array::from(vec![1, 2, 2]).with_data_type(INPUT)) as ArrayRef),
                input,
            )
        };
        let mut row = with_input(input, false, |args| SparkAvg::new().accumulator(args))?;
        row.update_batch(&[values()?])?;
        let mut distinct = with_input(input, true, |args| SparkAvg::new().accumulator(args))?;
        distinct.update_batch(&[values()?])?;
        let mut grouped = with_input(input, false, |args| {
            SparkAvg::new().create_groups_accumulator(args)
        })?;
        grouped.update_batch(&[values()?], &[0, 0, 0], None, 1)?;
        Ok((
            row.evaluate()?,
            distinct.evaluate()?,
            grouped.evaluate(EmitTo::All)?,
        ))
    }

    #[test]
    fn wide_decimal_averages_are_bounded_at_38_digits() -> Result<()> {
        // DataFusion sums a decimal(36, 2) in a Decimal256.
        let (row, distinct, grouped) = averages_of(&DataType::Decimal128(36, 2))?;
        assert_eq!(row, ScalarValue::Decimal128(Some(16_667), 38, 6));
        assert_eq!(distinct, ScalarValue::Decimal128(Some(15_000), 38, 6));
        let expected =
            Decimal128Array::from(vec![16_667]).with_data_type(DataType::Decimal128(38, 6));
        assert_eq!(grouped.as_primitive::<Decimal128Type>(), &expected);
        Ok(())
    }

    #[test]
    fn narrow_decimal_averages_widen_as_datafusion_does() -> Result<()> {
        // decimal(6, 2) as a Decimal32 averages to a Decimal64(10, 6).
        let (row, distinct, grouped) = averages_of(&DataType::Decimal32(6, 2))?;
        assert_eq!(row, ScalarValue::Decimal64(Some(16_667), 10, 6));
        assert_eq!(distinct, ScalarValue::Decimal64(Some(15_000), 10, 6));
        assert_eq!(grouped.data_type(), &DataType::Decimal64(10, 6));
        assert_eq!(grouped.as_primitive::<Decimal64Type>().value(0), 16_667);
        Ok(())
    }

    #[test]
    fn decimal_average_rounds_half_away_from_zero() -> Result<()> {
        assert_eq!(average(false, &[1, 2, 2])?, output(16_667));
        assert_eq!(average(false, &[-1, -2, -2])?, output(-16_667));
        assert_eq!(average(false, &half_way(1))?, output(313));
        assert_eq!(average(false, &half_way(-1))?, output(-313));
        assert_eq!(average(false, &[1, 2])?, output(15_000));
        assert_eq!(average(false, &[])?, ScalarValue::Decimal128(None, 14, 6));
        Ok(())
    }

    #[test]
    fn distinct_decimal_average_rounds_half_away_from_zero() -> Result<()> {
        // The distinct values 0.01, 0.02 and 0.05 average 0.0266666...
        assert_eq!(average(true, &[1, 2, 5, 5])?, output(26_667));
        Ok(())
    }

    #[test]
    fn sliding_decimal_average_rounds_half_away_from_zero() -> Result<()> {
        let mut accumulator = with_args(false, |args| SparkAvg::new().accumulator(args))?;
        accumulator.update_batch(&[decimals(&[1, 2, 2, 5])])?;
        accumulator.retract_batch(&[decimals(&[5])])?;
        assert_eq!(accumulator.evaluate()?, output(16_667));
        Ok(())
    }

    #[test]
    fn running_decimal_averages_are_those_of_each_prefix() -> Result<()> {
        let mut accumulator = with_args(false, |args| SparkAvg::new().accumulator(args))?;
        assert!(accumulator.supports_running_update());
        accumulator.update_batch(&[decimals(&[1])])?;
        let averages = accumulator.update_running(&[decimals(&[2, 2])], &[])?;
        assert_eq!(averages.as_ref(), outputs(&[15_000, 16_667]).as_ref());
        // The first row still belongs to the values before; then two runs start anew.
        let averages = accumulator.update_running(&[decimals(&[3, -1, -2, -2, 7])], &[1, 4])?;
        assert_eq!(
            averages.as_ref(),
            outputs(&[20_000, -10_000, -15_000, -16_667, 70_000]).as_ref()
        );
        // What follows goes on from the last run.
        accumulator.update_batch(&[decimals(&[8])])?;
        assert_eq!(accumulator.evaluate()?, output(75_000));

        let distinct = with_args(true, |args| SparkAvg::new().accumulator(args))?;
        assert!(!distinct.supports_running_update());
        Ok(())
    }

    #[test]
    fn sliding_decimal_averages_are_those_of_each_frame() -> Result<()> {
        let mut accumulator = with_args(false, |args| SparkAvg::new().accumulator(args))?;
        assert!(accumulator.supports_sliding_update());
        let values = [decimals(&[1, 2, 2, 5, -4])];
        let averages = accumulator.update_sliding(&values, &(0..0), &[0..1, 0..3])?;
        assert_eq!(averages.as_ref(), outputs(&[10_000, 16_667]).as_ref());
        // The state goes on from the last frame.
        let averages = accumulator.update_sliding(&values, &(0..3), &[1..4, 3..5])?;
        assert_eq!(averages.as_ref(), outputs(&[30_000, 5_000]).as_ref());
        assert_eq!(accumulator.evaluate()?, output(5_000));
        let averages = accumulator.update_sliding(&values, &(3..5), &[5..5])?;
        assert!(averages.is_null(0));
        Ok(())
    }

    #[test]
    fn grouped_decimal_averages_round_half_away_from_zero() -> Result<()> {
        let mut accumulator = with_args(false, |args| {
            SparkAvg::new().create_groups_accumulator(args)
        })?;
        let groups = [&[1, 2, 2][..], &[-1, -2, -2], &half_way(1)];
        let (values, indices): (Vec<i128>, Vec<usize>) = groups
            .iter()
            .enumerate()
            .flat_map(|(group, values)| values.iter().map(move |value| (*value, group)))
            .unzip();
        // A fourth group sees only a null.
        let values = Decimal128Array::from_iter(values.into_iter().map(Some).chain([None]))
            .with_data_type(INPUT);
        let indices = indices.into_iter().chain([3]).collect::<Vec<_>>();
        accumulator.update_batch(&[Arc::new(values)], &indices, None, 4)?;
        let averages = accumulator.evaluate(EmitTo::All)?;
        let expected = Decimal128Array::from(vec![Some(16_667), Some(-16_667), Some(313), None])
            .with_data_type(OUTPUT);
        assert_eq!(averages.as_primitive::<Decimal128Type>(), &expected);
        Ok(())
    }
}
