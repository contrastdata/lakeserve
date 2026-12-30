//! Spark's decimal addition, subtraction and multiplication where the exact result needs more
//! than 38 digits: the result type of `DecimalPrecision` with
//! `spark.sql.decimalOperations.allowPrecisionLoss` (the default), which gives up digits of the
//! scale, down to 6, to keep the integral digits, and the exact result rounded half up to it.
//! A result that still does not fit is an error under ANSI and NULL otherwise.
//! <https://github.com/apache/spark/blob/v4.1.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/analysis/DecimalPrecision.scala>

use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, BooleanBufferBuilder, PrimitiveArray};
use datafusion::arrow::buffer::NullBuffer;
use datafusion::arrow::datatypes::{DataType, Decimal128Type, i256};
use datafusion_common::utils::take_function_args;
use datafusion_common::{Result, exec_err};
use datafusion_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};

use crate::scalar::math::spark_decimal_divide::adjust_precision_scale;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DecimalOperation {
    Add,
    Subtract,
    Multiply,
}

impl DecimalOperation {
    /// The exact result's precision and scale, before Spark adjusts them to 38 digits.
    pub fn exact_type(self, (p1, s1): (u8, i8), (p2, s2): (u8, i8)) -> (i32, i32) {
        let (p1, s1, p2, s2) = (i32::from(p1), i32::from(s1), i32::from(p2), i32::from(s2));
        match self {
            Self::Add | Self::Subtract => {
                let scale = s1.max(s2);
                ((p1 - s1).max(p2 - s2) + scale + 1, scale)
            }
            Self::Multiply => (p1 + p2 + 1, s1 + s2),
        }
    }

    fn symbol(self) -> &'static str {
        match self {
            Self::Add => "+",
            Self::Subtract => "-",
            Self::Multiply => "*",
        }
    }
}

/// `left op right` of decimals of the given types, as Spark computes it.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkDecimalArithmetic {
    signature: Signature,
    operation: DecimalOperation,
    left: (u8, i8),
    right: (u8, i8),
    precision: u8,
    scale: i8,
    /// Whether overflow is an error (ANSI) instead of NULL.
    fail_on_overflow: bool,
}

impl SparkDecimalArithmetic {
    /// The built-in registration is stable across plans. The function's hash includes
    /// its operand types and overflow behavior, as well as the operation.
    pub fn into_udf(self) -> ScalarUDF {
        ScalarUDF::from(self).with_reuse_registration("lakeserve.spark_decimal_arithmetic")
    }

    pub fn new(
        operation: DecimalOperation,
        left: (u8, i8),
        right: (u8, i8),
        fail_on_overflow: bool,
    ) -> Self {
        let (precision, scale) = operation.exact_type(left, right);
        let (precision, scale) = adjust_precision_scale(precision, scale);
        Self {
            signature: Signature::exact(
                vec![
                    DataType::Decimal128(left.0, left.1),
                    DataType::Decimal128(right.0, right.1),
                ],
                Volatility::Immutable,
            ),
            operation,
            left,
            right,
            precision,
            scale,
            fail_on_overflow,
        }
    }

    pub fn operation(&self) -> DecimalOperation {
        self.operation
    }

    pub fn operands(&self) -> ((u8, i8), (u8, i8)) {
        (self.left, self.right)
    }

    pub fn fail_on_overflow(&self) -> bool {
        self.fail_on_overflow
    }

    pub fn result_type(&self) -> DataType {
        DataType::Decimal128(self.precision, self.scale)
    }

    /// [`Self::compute`] in 128 bits, if its powers of ten fit them.
    fn narrow(&self) -> Option<Narrow> {
        let pow = |exponent: i8| 10_i128.checked_pow(u32::try_from(exponent).ok()?);
        let (left_factor, right_factor, exact_scale) = match self.operation {
            DecimalOperation::Add | DecimalOperation::Subtract => {
                let scale = self.left.1.max(self.right.1);
                (pow(scale - self.left.1)?, pow(scale - self.right.1)?, scale)
            }
            DecimalOperation::Multiply => (1, 1, self.left.1 + self.right.1),
        };
        let digits = exact_scale - self.scale;
        let shift = if digits <= 0 {
            Shift::Up(pow(-digits)?)
        } else {
            Shift::Down(pow(digits)?)
        };
        Some(Narrow {
            operation: self.operation,
            left_factor,
            right_factor,
            shift,
        })
    }

    /// The exact result of one pair of values, rounded to the result scale; `None` if it
    /// overflows 256 bits.
    fn compute(&self, a: i128, b: i128) -> Option<i256> {
        let (a, b) = (i256::from_i128(a), i256::from_i128(b));
        let (exact, exact_scale) = match self.operation {
            DecimalOperation::Add | DecimalOperation::Subtract => {
                let scale = self.left.1.max(self.right.1);
                let a = a.checked_mul(pow10((scale - self.left.1) as u32)?)?;
                let b = b.checked_mul(pow10((scale - self.right.1) as u32)?)?;
                let value = match self.operation {
                    DecimalOperation::Add => a.checked_add(b)?,
                    _ => a.checked_sub(b)?,
                };
                (value, scale)
            }
            DecimalOperation::Multiply => (a.checked_mul(b)?, self.left.1 + self.right.1),
        };
        round_half_up(exact, i32::from(exact_scale) - i32::from(self.scale))
    }
}

/// [`SparkDecimalArithmetic::compute`] in 128 bits, with the powers of ten it needs worked out
/// once: exact wherever no step overflows them, which is nearly always, as the operands of
/// such arithmetic seldom need many of their 38 digits. A step that would overflow gives `None`,
/// and the pair is computed in 256 bits.
struct Narrow {
    operation: DecimalOperation,
    /// The factors that bring each operand of an addition or subtraction to the common scale.
    left_factor: i128,
    right_factor: i128,
    /// The factor to the result scale, or the divisor rounded off to reach it.
    shift: Shift,
}

enum Shift {
    Up(i128),
    Down(i128),
}

impl Narrow {
    #[inline]
    fn compute(&self, a: i128, b: i128) -> Option<i128> {
        let exact = match self.operation {
            DecimalOperation::Add => a
                .checked_mul(self.left_factor)?
                .checked_add(b.checked_mul(self.right_factor)?)?,
            DecimalOperation::Subtract => a
                .checked_mul(self.left_factor)?
                .checked_sub(b.checked_mul(self.right_factor)?)?,
            // Operands of at most 64 bits, as nearly all are, multiply without
            // overflow in 128.
            DecimalOperation::Multiply => match (i64::try_from(a), i64::try_from(b)) {
                (Ok(a), Ok(b)) => i128::from(a) * i128::from(b),
                _ => a.checked_mul(b)?,
            },
        };
        match self.shift {
            Shift::Up(1) => Some(exact),
            Shift::Up(factor) => exact.checked_mul(factor),
            Shift::Down(divisor) => {
                // Half away from zero, as `round_half_up`.
                let (quotient, remainder) = (exact / divisor, exact % divisor);
                Some(if remainder.abs() >= divisor - remainder.abs() {
                    quotient + remainder.signum()
                } else {
                    quotient
                })
            }
        }
    }
}

pub(crate) fn pow10(exponent: u32) -> Option<i256> {
    i256::from_i128(10).checked_pow(exponent)
}

/// `value` with its last `digits` digits rounded off, half away from zero.
pub(crate) fn round_half_up(value: i256, digits: i32) -> Option<i256> {
    if digits <= 0 {
        return value.checked_mul(pow10((-digits) as u32)?);
    }
    let divisor = pow10(digits as u32)?;
    let quotient = value.checked_div(divisor)?;
    let remainder = value.checked_rem(divisor)?;
    let twice = remainder.checked_mul(i256::from_i128(2))?;
    Some(if twice >= divisor {
        quotient.checked_add(i256::ONE)?
    } else if twice <= divisor.wrapping_neg() {
        quotient.checked_sub(i256::ONE)?
    } else {
        quotient
    })
}

impl ScalarUDFImpl for SparkDecimalArithmetic {
    fn name(&self) -> &str {
        "spark_decimal_arithmetic"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(self.result_type())
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let rows = args.number_rows;
        // The signature makes the arguments decimals of the operand types.
        let [left, right] = take_function_args(self.name(), args.args)?;
        let (left, right) = (left.to_array(rows)?, right.to_array(rows)?);
        let (a, b) = (
            left.as_primitive::<Decimal128Type>(),
            right.as_primitive::<Decimal128Type>(),
        );
        // A precision is at most 38, so the power fits either width.
        let limit = 10_i128.pow(u32::from(self.precision));
        let wide_limit = i256::from_i128(limit);
        let narrow = self.narrow();
        let value = |a: i128, b: i128| match narrow.as_ref().and_then(|n| n.compute(a, b)) {
            Some(v) => (v < limit && v > -limit).then_some(v),
            None => self
                .compute(a, b)
                .filter(|v| *v < wide_limit && *v > wide_limit.wrapping_neg())
                .and_then(|v| v.to_i128()),
        };
        // The values of the rows, over the operands' slices: a row with a null
        // operand takes zero under the null, and one whose result overflows
        // takes zero and is noted.
        let nulls = NullBuffer::union(a.nulls(), b.nulls());
        let mut values = Vec::with_capacity(rows);
        let mut overflowed = vec![];
        let pairs = a.values().iter().zip(b.values().iter()).enumerate();
        let direct_product = self.operation == DecimalOperation::Multiply
            && self.precision == 38
            && i16::from(self.left.1) + i16::from(self.right.1) == i16::from(self.scale)
            && nulls.is_none()
            && rows >= 128
            // Skip tiny or predominantly wide inputs before scanning individual
            // blocks. Every later product still checks its actual operands.
            && pairs.clone().take(16).all(|(_, (&x, &y))| i64::try_from(x).is_ok() && i64::try_from(y).is_ok());
        match &nulls {
            None if direct_product => {
                // Every signed i64 product has magnitude at most 2^126, which fits
                // DECIMAL(38). Test the actual values, since an operand type can be wider.
                // Short blocks keep the second pass local and bound fallback work.
                const BLOCK: usize = 128;
                for (i, (left, right)) in a
                    .values()
                    .chunks(BLOCK)
                    .zip(b.values().chunks(BLOCK))
                    .enumerate()
                {
                    let block = left.iter().zip(right);
                    if block
                        .clone()
                        .all(|(&x, &y)| i64::try_from(x).is_ok() && i64::try_from(y).is_ok())
                    {
                        values.extend(
                            block.map(|(&x, &y)| i128::from(x as i64) * i128::from(y as i64)),
                        );
                    } else {
                        for (j, (&x, &y)) in block.enumerate() {
                            let product = match (i64::try_from(x), i64::try_from(y)) {
                                (Ok(x), Ok(y)) => Some(i128::from(x) * i128::from(y)),
                                // No scale reduction follows this multiplication. An
                                // i128 overflow also overflows the smaller decimal range.
                                _ => x.checked_mul(y).filter(|v| *v > -limit && *v < limit),
                            };
                            values.push(product.unwrap_or_else(|| {
                                overflowed.push(i * BLOCK + j);
                                0
                            }));
                        }
                    }
                }
            }
            None => {
                for (row, (&a, &b)) in pairs {
                    values.push(value(a, b).unwrap_or_else(|| {
                        overflowed.push(row);
                        0
                    }));
                }
            }
            Some(nulls) => {
                for (row, (&a, &b)) in pairs {
                    values.push(if nulls.is_null(row) {
                        0
                    } else {
                        value(a, b).unwrap_or_else(|| {
                            overflowed.push(row);
                            0
                        })
                    });
                }
            }
        }
        let overflow = !overflowed.is_empty();
        if overflow && self.fail_on_overflow {
            return exec_err!(
                "[NUMERIC_VALUE_OUT_OF_RANGE] The result of {} does not fit in DECIMAL({}, {})",
                self.operation.symbol(),
                self.precision,
                self.scale
            );
        }
        let nulls = if overflow {
            let mut valid = BooleanBufferBuilder::new(rows);
            match &nulls {
                Some(nulls) => valid.append_buffer(nulls.inner()),
                None => valid.append_n(rows, true),
            }
            for row in overflowed {
                valid.set_bit(row, false);
            }
            Some(NullBuffer::new(valid.finish()))
        } else {
            nulls
        };
        let values: PrimitiveArray<Decimal128Type> = PrimitiveArray::new(values.into(), nulls)
            .with_precision_and_scale(self.precision, self.scale)?;
        Ok(ColumnarValue::Array(Arc::new(values) as ArrayRef))
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::Array;
    use datafusion_common::ScalarValue;
    use datafusion_common::config::ConfigOptions;

    use super::*;

    fn run(udf: &SparkDecimalArithmetic, a: i128, b: i128) -> Result<Option<i128>> {
        let (left, right) = udf.operands();
        let output = udf.invoke_with_args(ScalarFunctionArgs {
            args: vec![
                ColumnarValue::Scalar(ScalarValue::Decimal128(Some(a), left.0, left.1)),
                ColumnarValue::Scalar(ScalarValue::Decimal128(Some(b), right.0, right.1)),
            ],
            arg_fields: vec![],
            number_rows: 1,
            return_field: Arc::new(datafusion::arrow::datatypes::Field::new(
                "r",
                udf.result_type(),
                true,
            )),
            config_options: Arc::new(ConfigOptions::default()),
        })?;
        let array = output.to_array(1)?;
        let values = array.as_primitive::<Decimal128Type>();
        Ok(values.is_valid(0).then(|| values.value(0)))
    }

    #[test]
    fn wide_results_lose_scale_and_round_half_up() -> Result<()> {
        let wide = (38, 10);
        let add = SparkDecimalArithmetic::new(DecimalOperation::Add, wide, wide, true);
        assert_eq!(add.result_type(), DataType::Decimal128(38, 9));
        // 15.3333333333 + 0.0000000001 = 15.3333333334, at scale 9: 15.333333333.
        assert_eq!(run(&add, 153_333_333_333, 1)?, Some(15_333_333_333));
        // 0.0000000005 + 0 rounds up to 0.000000001.
        assert_eq!(run(&add, 5, 0)?, Some(1));
        assert_eq!(run(&add, -5, 0)?, Some(-1));
        let multiply = SparkDecimalArithmetic::new(DecimalOperation::Multiply, wide, (1, 0), true);
        assert_eq!(multiply.result_type(), DataType::Decimal128(38, 8));
        // 99999999999999999999999999.9999999999 * 3 = 299999999999999999999999999.9999999997,
        // which rounds to 300000000000000000000000000.00000000.
        let max = 999_999_999_999_999_999_999_999_999_999_999_999_i128;
        assert_eq!(run(&multiply, max, 3)?, Some(3 * 10_i128.pow(34)));
        let subtract = SparkDecimalArithmetic::new(DecimalOperation::Subtract, wide, wide, true);
        assert_eq!(run(&subtract, 153_333_333_333, -1)?, Some(15_333_333_333));
        Ok(())
    }

    /// The result of `compute` in 256 bits, with the range check of `invoke_with_args`.
    fn wide(udf: &SparkDecimalArithmetic, a: i128, b: i128) -> Option<i128> {
        let limit = i256::from_i128(10_i128.pow(u32::from(udf.precision)));
        udf.compute(a, b)
            .filter(|v| *v < limit && *v > limit.wrapping_neg())
            .and_then(|v| v.to_i128())
    }

    #[test]
    fn narrow_and_wide_arithmetic_agree() -> Result<()> {
        let types = [
            (38, 10),
            (32, 4),
            (16, 2),
            (15, 2),
            (38, 0),
            (1, 0),
            (20, 18),
            (10, 5),
        ];
        let operations = [
            DecimalOperation::Add,
            DecimalOperation::Subtract,
            DecimalOperation::Multiply,
        ];
        // Values from each type's edges and in between, of both signs.
        let values = |(precision, _): (u8, i8)| {
            let max = 10_i128.pow(u32::from(precision)) - 1;
            let mut values = vec![0, 1, 5, 9, 49, 50, 51, max, max / 2, max / 3, max / 7 + 5];
            values.extend((1..precision).map(|digits| 10_i128.pow(u32::from(digits)) / 2));
            let negated = values.iter().map(|v| -v).collect::<Vec<_>>();
            values.extend(negated);
            values
        };
        for operation in operations {
            for left in types {
                for right in types {
                    let udf = SparkDecimalArithmetic::new(operation, left, right, false);
                    for a in values(left) {
                        for b in values(right) {
                            assert_eq!(
                                run(&udf, a, b)?,
                                wide(&udf, a, b),
                                "{a} {} {b} for {left:?}, {right:?}",
                                operation.symbol()
                            );
                        }
                    }
                }
            }
        }
        Ok(())
    }

    #[test]
    fn null_operands_and_overflows_are_null_rows() -> Result<()> {
        use datafusion::arrow::array::Decimal128Array;
        let max = 999_999_999_999_999_999_999_999_999_999_999_999_i128;
        let udf = SparkDecimalArithmetic::new(DecimalOperation::Multiply, (38, 0), (38, 0), false);
        let left = Decimal128Array::from(vec![Some(2), None, Some(max), Some(-3)])
            .with_precision_and_scale(38, 0)?;
        let right = Decimal128Array::from(vec![Some(5), Some(1), Some(max), None])
            .with_precision_and_scale(38, 0)?;
        let output = udf.invoke_with_args(ScalarFunctionArgs {
            args: vec![
                ColumnarValue::Array(Arc::new(left)),
                ColumnarValue::Array(Arc::new(right)),
            ],
            arg_fields: vec![],
            number_rows: 4,
            return_field: Arc::new(datafusion::arrow::datatypes::Field::new(
                "r",
                udf.result_type(),
                true,
            )),
            config_options: Arc::new(ConfigOptions::default()),
        })?;
        let array = output.to_array(4)?;
        let values = array.as_primitive::<Decimal128Type>();
        let rows = (0..4)
            .map(|row| values.is_valid(row).then(|| values.value(row)))
            .collect::<Vec<_>>();
        assert_eq!(rows, vec![Some(10), None, None, None]);
        Ok(())
    }

    #[test]
    fn decimal_products_match_wide_reference_across_blocks_and_slices() -> Result<()> {
        use datafusion::arrow::array::Decimal128Array;
        use datafusion::arrow::datatypes::Field;

        let limit = 10_i128.pow(38);
        for (left, right) in [((38, 4), (19, 2)), ((38, 0), (38, 0)), ((38, 8), (38, 8))] {
            for len in [0, 1, 127, 128, 129, 385] {
                for with_nulls in [false, true] {
                    for with_overflow in [false, true] {
                        let mut xs = vec![Some(1_i128); len + 2];
                        let mut ys = vec![Some(-1_i128); len + 2];
                        for i in 0..len {
                            let (x, y) = match i {
                                0 => (i128::from(i64::MIN), i128::from(i64::MIN)),
                                1 => (i128::from(i64::MAX), i128::from(i64::MIN)),
                                127 => (i128::from(i64::MAX) + 1, -1),
                                128 => (-limit + 1, 1),
                                255 => (limit - 1, if with_overflow { 2 } else { 0 }),
                                256 => (-(limit / 2), if with_overflow { 2 } else { 1 }),
                                257 => (limit / 2, if with_overflow { 2 } else { 1 }),
                                _ => (i as i128 * 1_003_417, -107),
                            };
                            xs[i + 1] = if with_nulls && (i == 255 || i % 73 == 0) {
                                None
                            } else {
                                Some(x)
                            };
                            ys[i + 1] = if with_nulls && i % 87 == 0 {
                                None
                            } else {
                                Some(y)
                            };
                        }
                        let a = Decimal128Array::from(xs.clone())
                            .with_precision_and_scale(left.0, left.1)?
                            .slice(1, len);
                        let b = Decimal128Array::from(ys.clone())
                            .with_precision_and_scale(right.0, right.1)?
                            .slice(1, len);
                        for ansi in [false, true] {
                            let udf = SparkDecimalArithmetic::new(
                                DecimalOperation::Multiply,
                                left,
                                right,
                                ansi,
                            );
                            let mut overflow = false;
                            let expected = xs[1..1 + len]
                                .iter()
                                .zip(&ys[1..1 + len])
                                .map(|(x, y)| {
                                    let (x, y) = (x.as_ref()?, y.as_ref()?);
                                    let v = udf
                                        .compute(*x, *y)
                                        .and_then(|v| v.to_i128())
                                        .filter(|v| *v > -limit && *v < limit);
                                    overflow |= v.is_none();
                                    v
                                })
                                .collect::<Vec<_>>();
                            let actual = udf.invoke_with_args(ScalarFunctionArgs {
                                args: vec![
                                    ColumnarValue::Array(Arc::new(a.clone())),
                                    ColumnarValue::Array(Arc::new(b.clone())),
                                ],
                                arg_fields: vec![],
                                number_rows: len,
                                return_field: Arc::new(Field::new(
                                    "product",
                                    udf.result_type(),
                                    true,
                                )),
                                config_options: Arc::new(ConfigOptions::default()),
                            });
                            if ansi && overflow {
                                assert!(actual.is_err());
                            } else {
                                let result = actual?.to_array(len)?;
                                assert_eq!(result.data_type(), &udf.result_type());
                                assert_eq!(
                                    result
                                        .as_primitive::<Decimal128Type>()
                                        .iter()
                                        .collect::<Vec<_>>(),
                                    expected
                                );
                            }
                        }
                    }
                }
            }
        }
        Ok(())
    }

    #[test]
    fn overflow_fails_under_ansi_and_is_null_otherwise() -> Result<()> {
        let max = 999_999_999_999_999_999_999_999_999_999_999_999_i128;
        let ansi = SparkDecimalArithmetic::new(DecimalOperation::Multiply, (38, 0), (38, 0), true);
        assert!(run(&ansi, max, max).is_err());
        let lenient =
            SparkDecimalArithmetic::new(DecimalOperation::Multiply, (38, 0), (38, 0), false);
        assert_eq!(run(&lenient, max, max)?, None);
        Ok(())
    }
}
