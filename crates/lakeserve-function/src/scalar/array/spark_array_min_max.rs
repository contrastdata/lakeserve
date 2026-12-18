use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion_common::{Result, ScalarValue, internal_err, plan_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use datafusion_functions_nested::min_max::{array_max_udf, array_min_udf};

// Keep Spark's nullable return fields and untyped NULL handling here. DataFusion
// handles sliced/nullable parents and reduces primitive children in place.
fn element_return_type(name: &str, data_type: Option<&DataType>) -> Result<DataType> {
    match data_type {
        Some(DataType::List(field) | DataType::LargeList(field)) => Ok(field.data_type().clone()),
        Some(DataType::Null) => Ok(DataType::Null),
        _ => plan_err!("{name} can only accept List or LargeList."),
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct ArrayMin {
    signature: Signature,
}

impl Default for ArrayMin {
    fn default() -> Self {
        Self::new()
    }
}

impl ArrayMin {
    pub fn new() -> Self {
        Self {
            signature: Signature::array(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for ArrayMin {
    fn name(&self) -> &str {
        "array_min"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    /// Spark: `ArrayMin.nullable = true`, unconditional (an empty array yields NULL).
    /// <https://github.com/apache/spark/blob/v4.2.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/collectionOperations.scala#L2349>
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let data_type =
            element_return_type("ArrayMin", args.arg_fields.first().map(|f| f.data_type()))?;
        Ok(Arc::new(Field::new(self.name(), data_type, true)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if args.args.first().map(ColumnarValue::data_type) == Some(DataType::Null) {
            return Ok(ColumnarValue::Scalar(ScalarValue::Null));
        }
        array_min_udf().invoke_with_args(args)
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct ArrayMax {
    signature: Signature,
}

impl Default for ArrayMax {
    fn default() -> Self {
        Self::new()
    }
}

impl ArrayMax {
    pub fn new() -> Self {
        Self {
            signature: Signature::array(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for ArrayMax {
    fn name(&self) -> &str {
        "array_max"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    /// Spark: `ArrayMax.nullable = true`, unconditional (an empty array yields NULL).
    /// <https://github.com/apache/spark/blob/v4.2.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/collectionOperations.scala#L2422>
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let data_type =
            element_return_type("ArrayMax", args.arg_fields.first().map(|f| f.data_type()))?;
        Ok(Arc::new(Field::new(self.name(), data_type, true)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if args.args.first().map(ColumnarValue::data_type) == Some(DataType::Null) {
            return Ok(ColumnarValue::Scalar(ScalarValue::Null));
        }
        array_max_udf().invoke_with_args(args)
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{
        Array, ArrayRef, AsArray, Float64Array, Int64Array, LargeListArray, ListArray,
    };
    use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer};
    use datafusion::arrow::datatypes::{Float64Type, Int64Type};
    use datafusion_common::config::ConfigOptions;

    use super::*;

    fn evaluate(op: &dyn ScalarUDFImpl, input: ArrayRef, ty: DataType) -> Result<ArrayRef> {
        let number_rows = input.len();
        let field = Field::new("a", input.data_type().clone(), true);
        op.invoke_with_args(ScalarFunctionArgs {
            args: vec![ColumnarValue::Array(input)],
            arg_fields: vec![Arc::new(field)],
            number_rows,
            return_field: Arc::new(Field::new(op.name(), ty, true)),
            config_options: Arc::new(ConfigOptions::default()),
        })?
        .into_array(number_rows)
    }

    #[test]
    fn sliced_large_list_handles_empty_null_and_long_rows() -> Result<()> {
        let values = Int64Array::from_iter(
            [Some(-8), Some(44), None, Some(1), None, Some(-3)]
                .into_iter()
                .chain((0..70).map(Some)),
        );
        let list: ArrayRef = Arc::new(
            LargeListArray::try_new(
                Arc::new(Field::new_list_field(DataType::Int64, true)),
                OffsetBuffer::from_lengths([1, 1, 0, 1, 3, 70]),
                Arc::new(values),
                Some(NullBuffer::from(vec![true, false, true, true, true, true])),
            )?
            .slice(1, 5),
        );
        let min = evaluate(&ArrayMin::new(), Arc::clone(&list), DataType::Int64)?;
        let max = evaluate(&ArrayMax::new(), list, DataType::Int64)?;
        assert_eq!(
            min.as_primitive::<Int64Type>(),
            &Int64Array::from(vec![None, None, None, Some(-3), Some(0)])
        );
        assert_eq!(
            max.as_primitive::<Int64Type>(),
            &Int64Array::from(vec![None, None, None, Some(1), Some(69)])
        );
        Ok(())
    }

    #[test]
    fn short_float_lists_match_the_arrow_reduction_used_by_accumulators() -> Result<()> {
        let values = Float64Array::from(vec![f64::NAN, 1., 0., -0., -f64::NAN, -1.]);
        let list: ArrayRef = Arc::new(ListArray::try_new(
            Arc::new(Field::new_list_field(DataType::Float64, false)),
            OffsetBuffer::from_lengths([2, 2, 2]),
            Arc::new(values.clone()),
            None,
        )?);
        let min = evaluate(&ArrayMin::new(), Arc::clone(&list), DataType::Float64)?;
        let max = evaluate(&ArrayMax::new(), list, DataType::Float64)?;
        for i in 0..3 {
            let pair = values.slice(i * 2, 2);
            assert_eq!(
                Some(min.as_primitive::<Float64Type>().value(i).to_bits()),
                datafusion::arrow::compute::min(&pair).map(f64::to_bits)
            );
            assert_eq!(
                Some(max.as_primitive::<Float64Type>().value(i).to_bits()),
                datafusion::arrow::compute::max(&pair).map(f64::to_bits)
            );
        }
        Ok(())
    }
}
