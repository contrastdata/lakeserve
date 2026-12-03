//! Spark's `zip_with(left, right, (x, y) -> ...)`: the lambda over the elements of two arrays at
//! the same positions, the shorter array padded with NULLs; NULL if either array is NULL.
//! <https://github.com/apache/spark/blob/v4.1.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/higherOrderFunctions.scala>

use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, ListArray, UInt32Builder, new_empty_array,
};
use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer};
use datafusion::arrow::compute::{take, take_arrays};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion_common::{Result, ScalarValue, exec_err, plan_err};
use datafusion_expr::{
    ColumnarValue, Expr, HigherOrderFunctionArgs, HigherOrderReturnFieldArgs, HigherOrderSignature,
    HigherOrderUDFImpl, LambdaParametersProgress, ValueOrLambda, Volatility,
};

use crate::scalar::array::lambda_utils::values_lambda_triple;

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkZipWith {
    signature: HigherOrderSignature,
}

impl Default for SparkZipWith {
    fn default() -> Self {
        Self::new()
    }
}

impl SparkZipWith {
    pub fn new() -> Self {
        Self {
            signature: HigherOrderSignature::exact(
                vec![
                    ValueOrLambda::Value(()),
                    ValueOrLambda::Value(()),
                    ValueOrLambda::Lambda(()),
                ],
                Volatility::Immutable,
            ),
        }
    }
}

fn element_field(name: &str, list: &DataType) -> Result<FieldRef> {
    match list {
        DataType::List(field) => Ok(Arc::clone(field)),
        other => plan_err!("{name} expected an array, got {other}"),
    }
}

impl HigherOrderUDFImpl for SparkZipWith {
    fn name(&self) -> &str {
        "zip_with"
    }

    fn signature(&self) -> &HigherOrderSignature {
        &self.signature
    }

    fn short_circuits(&self) -> bool {
        // The lambda is never evaluated for null arrays.
        true
    }

    fn conditional_arguments<'a>(
        &self,
        args: &'a [Expr],
    ) -> Option<(Vec<&'a Expr>, Vec<&'a Expr>)> {
        let (lambda, arrays) = args.split_last()?;
        Some((arrays.iter().collect(), vec![lambda]))
    }

    fn lambda_parameters(
        &self,
        _step: usize,
        fields: &[ValueOrLambda<FieldRef, Option<FieldRef>>],
    ) -> Result<LambdaParametersProgress> {
        let (left, right, _) = values_lambda_triple(self.name(), fields)?;
        // An element past the end of the shorter array is NULL.
        let parameter = |list: &FieldRef| -> Result<FieldRef> {
            let element = element_field(self.name(), list.data_type())?;
            Ok(Arc::new(element.as_ref().clone().with_nullable(true)))
        };
        Ok(LambdaParametersProgress::Complete(vec![vec![
            parameter(left)?,
            parameter(right)?,
        ]]))
    }

    fn return_field_from_args(&self, args: HigherOrderReturnFieldArgs) -> Result<FieldRef> {
        let (left, right, lambda) = values_lambda_triple(self.name(), args.arg_fields)?;
        let element = Field::new(
            Field::LIST_FIELD_DEFAULT_NAME,
            lambda.data_type().clone(),
            lambda.is_nullable(),
        );
        Ok(Arc::new(Field::new(
            "",
            DataType::List(Arc::new(element)),
            left.is_nullable() || right.is_nullable(),
        )))
    }

    fn invoke_with_args(&self, args: HigherOrderFunctionArgs) -> Result<ColumnarValue> {
        let rows = args.number_rows;
        let (left, right, lambda) = values_lambda_triple(self.name(), &args.args)?;
        let (left, right) = (left.to_array(rows)?, right.to_array(rows)?);
        if left.null_count() == rows || right.null_count() == rows {
            return Ok(ColumnarValue::Scalar(ScalarValue::try_new_null(
                args.return_type(),
            )?));
        }
        let (left, right) = (left.as_list::<i32>(), right.as_list::<i32>());
        let DataType::List(field) = args.return_field.data_type() else {
            return exec_err!(
                "zip_with expected to return an array, got {}",
                args.return_field
            );
        };

        let mut offsets = Vec::with_capacity(rows + 1);
        offsets.push(0_i32);
        let mut left_indices = UInt32Builder::new();
        let mut right_indices = UInt32Builder::new();
        let mut row_numbers = UInt32Builder::new();
        let mut valid = Vec::with_capacity(rows);
        for row in 0..rows {
            let mut length = 0;
            let is_valid = left.is_valid(row) && right.is_valid(row);
            if is_valid {
                let left_range = left.value_offsets()[row]..left.value_offsets()[row + 1];
                let right_range = right.value_offsets()[row]..right.value_offsets()[row + 1];
                length = left_range.len().max(right_range.len());
                for k in 0..length {
                    left_indices.append_option(
                        (k < left_range.len()).then(|| left_range.start as u32 + k as u32),
                    );
                    right_indices.append_option(
                        (k < right_range.len()).then(|| right_range.start as u32 + k as u32),
                    );
                    row_numbers.append_value(row as u32);
                }
            }
            valid.push(is_valid);
            let end = offsets[offsets.len() - 1] + i32::try_from(length).unwrap_or(i32::MAX);
            offsets.push(end);
        }
        let (left_indices, right_indices, row_numbers) = (
            left_indices.finish(),
            right_indices.finish(),
            row_numbers.finish(),
        );
        let values = if row_numbers.is_empty() {
            new_empty_array(field.data_type())
        } else {
            let left_values = take(left.values(), &left_indices, None)?;
            let right_values = take(right.values(), &right_indices, None)?;
            let left_param = || Ok(Arc::clone(&left_values));
            let right_param = || Ok(Arc::clone(&right_values));
            lambda
                .evaluate(&[&left_param, &right_param], |arrays| {
                    Ok(take_arrays(arrays, &row_numbers, None)?)
                })?
                .into_array(row_numbers.len())?
        };
        Ok(ColumnarValue::Array(Arc::new(ListArray::try_new(
            Arc::clone(field),
            OffsetBuffer::new(offsets.into()),
            values,
            Some(NullBuffer::from(valid)),
        )?) as ArrayRef))
    }

    fn coerce_value_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let as_list = |t: &DataType| -> Result<DataType> {
            match t {
                DataType::List(field)
                | DataType::LargeList(field)
                | DataType::FixedSizeList(field, _)
                | DataType::ListView(field)
                | DataType::LargeListView(field) => Ok(DataType::List(Arc::clone(field))),
                DataType::Null => Ok(DataType::List(Arc::new(Field::new_list_field(
                    DataType::Null,
                    true,
                )))),
                other => plan_err!("zip_with expected arrays, got {other}"),
            }
        };
        match arg_types {
            [left, right] => Ok(vec![as_list(left)?, as_list(right)?]),
            _ => plan_err!("zip_with expects two arrays, got {arg_types:?}"),
        }
    }
}
