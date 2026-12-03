use std::fmt::Debug;
use std::marker::PhantomData;
use std::mem::size_of_val;
use std::sync::{Arc, LazyLock};

use datafusion::arrow::array::{
    ArrayRef, ArrowNativeTypeOp, AsArray, BooleanArray, PrimitiveArray,
};
use datafusion::arrow::compute::DecimalCast;
use datafusion::arrow::datatypes::{
    ArrowNativeType, ArrowPrimitiveType, DataType, Decimal32Type, Decimal64Type, Decimal128Type,
    Decimal256Type, DecimalType, FieldRef, UInt64Type,
};
use datafusion::functions_aggregate::average::Avg;
use datafusion_common::{Result, ScalarValue, exec_datafusion_err, exec_err, internal_err};
use datafusion_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion_expr::utils::AggregateOrderSensitivity;
use datafusion_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, Documentation, EmitTo, GroupsAccumulator,
    ReversedUDAF, Signature,
};

pub fn spark_avg_udaf() -> Arc<AggregateUDF> {
    static AVG: LazyLock<Arc<AggregateUDF>> = LazyLock::new(|| {
        Arc::new(AggregateUDF::from(SparkAvg::new()).with_reuse_registration("lakeserve.spark_avg"))
    });
    Arc::clone(&AVG)
}

/// Spark's `avg`: DataFusion's [`Avg`] with decimal averages rounded half away from zero (Spark's
/// `ROUND_HALF_UP`), where DataFusion truncates.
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

/// Calls `$build::<I, S>(..)` for a decimal input type `I` and the type `S` that upstream
/// accumulates its sum in.
macro_rules! with_decimal_types {
    ($input:expr, $sum:expr, $build:ident($($arg:expr),*)) => {
        match ($input, $sum) {
            (DataType::Decimal32(..), DataType::Decimal64(..)) => {
                $build::<Decimal32Type, Decimal64Type>($($arg),*)
            }
            (DataType::Decimal32(..), DataType::Decimal128(..)) => {
                $build::<Decimal32Type, Decimal128Type>($($arg),*)
            }
            (DataType::Decimal64(..), DataType::Decimal64(..)) => {
                $build::<Decimal64Type, Decimal64Type>($($arg),*)
            }
            (DataType::Decimal64(..), DataType::Decimal128(..)) => {
                $build::<Decimal64Type, Decimal128Type>($($arg),*)
            }
            (DataType::Decimal128(..), DataType::Decimal128(..)) => {
                $build::<Decimal128Type, Decimal128Type>($($arg),*)
            }
            (DataType::Decimal128(..), DataType::Decimal256(..)) => {
                $build::<Decimal128Type, Decimal256Type>($($arg),*)
            }
            (DataType::Decimal256(..), DataType::Decimal256(..)) => {
                $build::<Decimal256Type, Decimal256Type>($($arg),*)
            }
            (input, sum) => internal_err!("avg cannot accumulate {input} as {sum}"),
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
        self.inner.return_type(arg_types)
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
        with_decimal_types!(
            &input_type,
            &sum_type,
            rounded_accumulator(inner, distinct, &sum_type, return_type)
        )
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
        with_decimal_types!(
            &input_type,
            &sum_type,
            rounded_groups_accumulator(inner, &sum_type, return_type)
        )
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

    /// The average of `count` values that add up to `sum`, in the output type `I`.
    fn average<I: DecimalType>(&self, sum: S::Native, count: u64) -> Result<I::Native>
    where
        I::Native: DecimalCast,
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
        I::Native::from_decimal(rounded).ok_or_else(|| {
            exec_datafusion_err!(
                "Arithmetic overflow in avg: the computed average does not fit the output type"
            )
        })
    }
}

/// Reads the sum and the count of the averaged values from an upstream accumulator's state.
type ReadState<S> = fn(&[ScalarValue]) -> Result<(Option<<S as ArrowPrimitiveType>::Native>, u64)>;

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

fn rounded_accumulator<I, S>(
    inner: Box<dyn Accumulator>,
    distinct: bool,
    sum_type: &DataType,
    return_type: DataType,
) -> Result<Box<dyn Accumulator>>
where
    I: DecimalType + Debug,
    S: DecimalType + Debug,
    I::Native: Into<S::Native> + DecimalCast,
    S::Native: DecimalCast,
{
    let read_state: ReadState<S> = if distinct {
        distinct_sum_and_count::<I, S>
    } else {
        sum_and_count::<S>
    };
    Ok(Box::new(RoundedAvgAccumulator::<I, S> {
        inner,
        read_state,
        average: DecimalAverage::try_new(sum_type, &return_type)?,
        return_type,
        _input: PhantomData,
    }))
}

fn rounded_groups_accumulator<I, S>(
    inner: Box<dyn GroupsAccumulator>,
    sum_type: &DataType,
    return_type: DataType,
) -> Result<Box<dyn GroupsAccumulator>>
where
    I: DecimalType,
    S: DecimalType,
    I::Native: DecimalCast,
    S::Native: DecimalCast,
{
    Ok(Box::new(RoundedAvgGroupsAccumulator::<I, S> {
        inner,
        average: DecimalAverage::try_new(sum_type, &return_type)?,
        return_type,
        _input: PhantomData,
    }))
}

/// An upstream decimal `avg` accumulator whose result is rounded.
#[derive(Debug)]
struct RoundedAvgAccumulator<I: DecimalType, S: DecimalType> {
    inner: Box<dyn Accumulator>,
    read_state: ReadState<S>,
    average: DecimalAverage<S>,
    return_type: DataType,
    _input: PhantomData<I>,
}

impl<I, S> Accumulator for RoundedAvgAccumulator<I, S>
where
    I: DecimalType + Debug,
    S: DecimalType + Debug,
    I::Native: DecimalCast,
    S::Native: DecimalCast,
{
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        self.inner.update_batch(values)
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        let (sum, count) = (self.read_state)(&self.inner.state()?)?;
        let average = match sum {
            Some(sum) if count > 0 => Some(self.average.average::<I>(sum, count)?),
            _ => None,
        };
        ScalarValue::new_primitive::<I>(average, &self.return_type)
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
}

/// An upstream decimal `avg` groups accumulator whose results are rounded.
struct RoundedAvgGroupsAccumulator<I: DecimalType, S: DecimalType> {
    inner: Box<dyn GroupsAccumulator>,
    average: DecimalAverage<S>,
    return_type: DataType,
    _input: PhantomData<I>,
}

impl<I, S> GroupsAccumulator for RoundedAvgGroupsAccumulator<I, S>
where
    I: DecimalType,
    S: DecimalType,
    I::Native: DecimalCast,
    S::Native: DecimalCast,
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
                sum.map(|sum| self.average.average::<I>(sum, *count))
                    .transpose()
            })
            .collect::<Result<PrimitiveArray<I>>>()?;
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
    fn with_args<T>(distinct: bool, create: impl FnOnce(AccumulatorArgs) -> T) -> T {
        let field: FieldRef = Arc::new(Field::new("x", INPUT, true));
        let schema = Schema::new(vec![Arc::clone(&field)]);
        let exprs: Vec<Arc<dyn PhysicalExpr>> = vec![Arc::new(Column::new("x", 0))];
        let fields = [field];
        create(AccumulatorArgs {
            return_field: Arc::new(Field::new("avg", OUTPUT, true)),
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

    /// 0.01 and 31 zeros average 0.0003125, half way between two outputs.
    fn half_way(sign: i128) -> Vec<i128> {
        let mut values = vec![0; 32];
        values[0] = sign;
        values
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
