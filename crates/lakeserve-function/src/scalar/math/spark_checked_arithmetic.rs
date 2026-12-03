use std::fmt::Display;

use datafusion::arrow::array::{ArrayRef, ArrowNativeTypeOp, ArrowPrimitiveType, AsArray, Datum};
use datafusion::arrow::compute::kernels::numeric::{add, mul, sub};
use datafusion::arrow::datatypes::{DataType, Int8Type, Int16Type};
use datafusion::arrow::error::ArrowError;
use datafusion::physical_expr_common::datum::apply;
use datafusion_common::{DataFusionError, Result, internal_err, plan_err};
use datafusion_expr::interval_arithmetic::{Interval, apply_operator};
use datafusion_expr::sort_properties::{ExprProperties, SortProperties};
use datafusion_expr::{
    ColumnarValue, Operator, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};

use crate::error::arithmetic_overflow_err;

type Kernel = fn(&dyn Datum, &dyn Datum) -> Result<ArrayRef, ArrowError>;

/// Spark's integral `+`, `-` and `*` in ANSI mode, which raise an overflow error instead of
/// wrapping.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkCheckedArithmetic {
    operator: Operator,
    signature: Signature,
}

impl SparkCheckedArithmetic {
    pub fn new(operator: Operator) -> Option<Self> {
        matches!(
            operator,
            Operator::Plus | Operator::Minus | Operator::Multiply
        )
        .then(|| Self {
            operator,
            signature: Signature::user_defined(Volatility::Immutable),
        })
    }

    pub fn from_name(name: &str) -> Option<Self> {
        Self::new(match name {
            "checked_add" => Operator::Plus,
            "checked_subtract" => Operator::Minus,
            "checked_multiply" => Operator::Multiply,
            _ => return None,
        })
    }

    pub fn into_udf(self) -> datafusion_expr::ScalarUDF {
        let registration = match self.operator {
            Operator::Plus => "lakeserve.checked_add",
            Operator::Minus => "lakeserve.checked_subtract",
            _ => "lakeserve.checked_multiply",
        };
        datafusion_expr::ScalarUDF::from(self).with_reuse_registration(registration)
    }

    pub fn operator(&self) -> Operator {
        self.operator
    }

    fn kernel(&self) -> Kernel {
        match self.operator {
            Operator::Plus => add,
            Operator::Minus => sub,
            _ => mul,
        }
    }

    /// Spark's error for an operation of `left` and `right` that overflows `data_type`.
    fn overflow_error(
        &self,
        left: &ColumnarValue,
        right: &ColumnarValue,
        data_type: &DataType,
    ) -> Result<DataFusionError> {
        let try_function = match self.operator {
            Operator::Plus => "try_add",
            Operator::Minus => "try_subtract",
            _ => "try_multiply",
        };
        let message = match data_type {
            DataType::Int8 => {
                self.binary_overflow_message::<Int8Type>(left, right, try_function)?
            }
            DataType::Int16 => {
                self.binary_overflow_message::<Int16Type>(left, right, try_function)?
            }
            _ => return Ok(arithmetic_overflow_err(data_type, Some(try_function))),
        };
        Ok(DataFusionError::ArrowError(
            Box::new(ArrowError::ArithmeticOverflow(message)),
            None,
        ))
    }

    /// Spark's error for a byte or short operation, which names the first overflowing operands.
    fn binary_overflow_message<T>(
        &self,
        left: &ColumnarValue,
        right: &ColumnarValue,
        try_function: &str,
    ) -> Result<String>
    where
        T: ArrowPrimitiveType,
        T::Native: Display,
    {
        let arrays = ColumnarValue::values_to_arrays(&[left.clone(), right.clone()])?;
        let (left, right) = (arrays[0].as_primitive::<T>(), arrays[1].as_primitive::<T>());
        let overflows = |l: T::Native, r: T::Native| match self.operator {
            Operator::Plus => l.add_checked(r).is_err(),
            Operator::Minus => l.sub_checked(r).is_err(),
            _ => l.mul_checked(r).is_err(),
        };
        let Some((l, r)) = left.iter().zip(right.iter()).find_map(|pair| match pair {
            (Some(l), Some(r)) if overflows(l, r) => Some((l, r)),
            _ => None,
        }) else {
            return internal_err!("{} reported an overflow without one", self.name());
        };
        // Spark formats byte operands as shorts here.
        Ok(format!(
            "[BINARY_ARITHMETIC_OVERFLOW] {l}S {} {r}S caused overflow. Use `{try_function}` to \
             ignore overflow problem and return NULL. SQLSTATE: 22003",
            self.operator
        ))
    }
}

/// The wider of two signed integer types, which both operands are coerced to.
fn common_integer_type(arg_types: &[DataType]) -> Result<DataType> {
    match arg_types {
        [left, right] if left.is_signed_integer() && right.is_signed_integer() => {
            Ok(if left.primitive_width() >= right.primitive_width() {
                left.clone()
            } else {
                right.clone()
            })
        }
        _ => plan_err!("checked arithmetic expects two signed integers, got {arg_types:?}"),
    }
}

impl ScalarUDFImpl for SparkCheckedArithmetic {
    fn name(&self) -> &str {
        match self.operator {
            Operator::Plus => "checked_add",
            Operator::Minus => "checked_subtract",
            _ => "checked_multiply",
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        common_integer_type(arg_types)
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let data_type = common_integer_type(arg_types)?;
        Ok(vec![data_type.clone(), data_type])
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [left, right] = args.args.as_slice() else {
            return internal_err!("{} expects two arguments", self.name());
        };
        apply(left, right, self.kernel()).or_else(|error| match error {
            DataFusionError::ArrowError(error, _)
                if matches!(*error, ArrowError::ArithmeticOverflow(_)) =>
            {
                Err(self.overflow_error(left, right, args.return_type())?)
            }
            error => Err(error),
        })
    }

    fn evaluate_bounds(&self, input: &[&Interval]) -> Result<Interval> {
        let [left, right] = input else {
            return internal_err!("{} expects two arguments", self.name());
        };
        apply_operator(&self.operator, left, right)
    }

    /// An operation that cannot wrap keeps the order of a sum or difference.
    fn output_ordering(&self, input: &[ExprProperties]) -> Result<SortProperties> {
        let [left, right] = input else {
            return internal_err!("{} expects two arguments", self.name());
        };
        Ok(match self.operator {
            Operator::Plus => left.sort_properties.add(&right.sort_properties),
            Operator::Minus => left.sort_properties.sub(&right.sort_properties),
            _ => SortProperties::Unordered,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{Int8Array, Int16Array, Int32Array, Int64Array};
    use datafusion::arrow::datatypes::Field;
    use datafusion_common::ScalarValue;
    use datafusion_common::config::ConfigOptions;

    use super::*;

    fn invoke(
        operator: Operator,
        left: ColumnarValue,
        right: ColumnarValue,
    ) -> Result<ColumnarValue> {
        let Some(function) = SparkCheckedArithmetic::new(operator) else {
            return internal_err!("unsupported operator {operator}");
        };
        let data_type = left.data_type();
        let arg_fields = vec![
            Arc::new(Field::new("left", data_type.clone(), true)),
            Arc::new(Field::new("right", data_type.clone(), true)),
        ];
        function.invoke_with_args(ScalarFunctionArgs {
            number_rows: 2,
            args: vec![left, right],
            arg_fields,
            return_field: Arc::new(Field::new("result", data_type, true)),
            config_options: Arc::new(ConfigOptions::default()),
        })
    }

    fn overflow_message(
        operator: Operator,
        left: ColumnarValue,
        right: ColumnarValue,
    ) -> Result<String> {
        match invoke(operator, left, right) {
            Err(DataFusionError::ArrowError(error, _)) => match *error {
                ArrowError::ArithmeticOverflow(message) => Ok(message),
                error => internal_err!("unexpected error {error}"),
            },
            Err(error) => internal_err!("unexpected error {error}"),
            Ok(_) => internal_err!("{operator} did not overflow"),
        }
    }

    fn array(array: impl datafusion::arrow::array::Array + 'static) -> ColumnarValue {
        ColumnarValue::Array(Arc::new(array))
    }

    #[test]
    fn integer_overflow_raises_spark_error() -> Result<()> {
        assert_eq!(
            overflow_message(
                Operator::Plus,
                array(Int32Array::from(vec![Some(1), Some(i32::MAX)])),
                ColumnarValue::Scalar(ScalarValue::Int32(Some(1))),
            )?,
            "[ARITHMETIC_OVERFLOW] integer overflow. Use 'try_add' to tolerate overflow and \
             return NULL instead. If necessary set \"spark.sql.ansi.enabled\" to \"false\" to \
             bypass this error. SQLSTATE: 22003"
        );
        assert_eq!(
            overflow_message(
                Operator::Multiply,
                ColumnarValue::Scalar(ScalarValue::Int64(Some(1 << 32))),
                ColumnarValue::Scalar(ScalarValue::Int64(Some(1 << 32))),
            )?,
            "[ARITHMETIC_OVERFLOW] long overflow. Use 'try_multiply' to tolerate overflow and \
             return NULL instead. If necessary set \"spark.sql.ansi.enabled\" to \"false\" to \
             bypass this error. SQLSTATE: 22003"
        );
        Ok(())
    }

    #[test]
    fn small_integer_overflow_names_the_operands() -> Result<()> {
        assert_eq!(
            overflow_message(
                Operator::Minus,
                array(Int16Array::from(vec![None, Some(0), Some(i16::MIN)])),
                array(Int16Array::from(vec![Some(1), Some(1), Some(1)])),
            )?,
            "[BINARY_ARITHMETIC_OVERFLOW] -32768S - 1S caused overflow. Use `try_subtract` to \
             ignore overflow problem and return NULL. SQLSTATE: 22003"
        );
        assert_eq!(
            overflow_message(
                Operator::Multiply,
                array(Int8Array::from(vec![Some(2), Some(16)])),
                ColumnarValue::Scalar(ScalarValue::Int8(Some(16))),
            )?,
            "[BINARY_ARITHMETIC_OVERFLOW] 16S * 16S caused overflow. Use `try_multiply` to \
             ignore overflow problem and return NULL. SQLSTATE: 22003"
        );
        Ok(())
    }

    #[test]
    fn operations_within_range_and_nulls_succeed() -> Result<()> {
        let ColumnarValue::Array(result) = invoke(
            Operator::Minus,
            array(Int64Array::from(vec![Some(i64::MIN + 1), None])),
            ColumnarValue::Scalar(ScalarValue::Int64(Some(1))),
        )?
        else {
            return internal_err!("expected an array");
        };
        assert_eq!(
            result.as_primitive::<datafusion::arrow::datatypes::Int64Type>(),
            &Int64Array::from(vec![Some(i64::MIN), None])
        );
        Ok(())
    }

    #[test]
    fn operands_are_coerced_to_the_wider_integer() -> Result<()> {
        let Some(function) = SparkCheckedArithmetic::new(Operator::Plus) else {
            return internal_err!("expected addition");
        };
        assert_eq!(
            function.coerce_types(&[DataType::Int8, DataType::Int32])?,
            vec![DataType::Int32, DataType::Int32]
        );
        assert!(
            function
                .coerce_types(&[DataType::Int32, DataType::Float64])
                .is_err()
        );
        Ok(())
    }
}
