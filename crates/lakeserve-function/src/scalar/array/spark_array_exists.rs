/// Spark-compatible `exists(array, predicate)` higher-order function.
///
/// Spark semantics (`ArrayExists`, three-valued logic, the modern default):
/// - array `NULL` → `NULL`
/// - some element makes the predicate `true` → `true` (short-circuit)
/// - else if some element makes the predicate `NULL` → `NULL`
/// - else (including the empty array) → `false`
///
/// The predicate must return `BooleanType`. Unlike `filter`/`transform`, the
/// lambda takes exactly **one** parameter (the element); there is no index
/// parameter, so no `index_first` rewrite is needed.
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion_common::Result;
use datafusion_expr::{
    ColumnarValue, HigherOrderFunctionArgs, HigherOrderReturnFieldArgs, HigherOrderSignature,
    HigherOrderUDFImpl, LambdaParametersProgress, ValueOrLambda,
};

use super::lambda_utils::{
    coerce_single_list_arg, invoke_boolean_reduce, list_element_field, value_lambda_pair,
    value_lambda_signature,
};

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkArrayExists {
    signature: HigherOrderSignature,
}

impl Default for SparkArrayExists {
    fn default() -> Self {
        Self::new()
    }
}

impl SparkArrayExists {
    pub fn new() -> Self {
        Self {
            signature: value_lambda_signature(),
        }
    }
}

impl HigherOrderUDFImpl for SparkArrayExists {
    fn name(&self) -> &str {
        "exists"
    }

    fn signature(&self) -> &HigherOrderSignature {
        &self.signature
    }

    fn lambda_parameters(
        &self,
        _step: usize,
        fields: &[ValueOrLambda<FieldRef, Option<FieldRef>>],
    ) -> Result<LambdaParametersProgress> {
        let (list, _lambda) = value_lambda_pair(self.name(), fields)?;
        let element = list_element_field(self.name(), list)?;
        Ok(LambdaParametersProgress::Complete(vec![vec![element]]))
    }

    fn return_field_from_args(&self, args: HigherOrderReturnFieldArgs) -> Result<FieldRef> {
        let (_list, _lambda) = value_lambda_pair(self.name(), args.arg_fields)?;
        // Boolean per row, nullable: three-valued logic can yield NULL even when
        // the input array column is not nullable.
        Ok(Arc::new(Field::new("", DataType::Boolean, true)))
    }

    fn invoke_with_args(&self, args: HigherOrderFunctionArgs) -> Result<ColumnarValue> {
        invoke_boolean_reduce(self.name(), &args, true)
    }

    fn coerce_value_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        coerce_single_list_arg(self.name(), arg_types)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use datafusion::arrow::array::{
        Array, ArrayRef, BooleanArray, Int32Array, ListArray, RecordBatch,
    };
    use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer};
    use datafusion_common::{DFSchema, ScalarValue};
    use datafusion_expr::execution_props::ExecutionProps;
    use datafusion_expr::expr::{HigherOrderFunction, LambdaVariable};
    use datafusion_expr::physical_planning_context::PhysicalPlanningContext;
    use datafusion_expr::{Expr, HigherOrderUDF, col, lambda, lit};
    use datafusion_physical_expr::create_physical_expr;

    use super::*;
    use crate::scalar::array::spark_array_forall::SparkArrayForall;

    /// `[[1, 2], [], NULL, [3, NULL]]`
    fn mixed_rows() -> ListArray {
        ListArray::new(
            Arc::new(Field::new_list_field(DataType::Int32, true)),
            OffsetBuffer::<i32>::from_lengths(vec![2, 0, 0, 2]),
            Arc::new(Int32Array::from(vec![Some(1), Some(2), Some(3), None])),
            Some(NullBuffer::from(vec![true, true, false, true])),
        )
    }

    fn single_row(values: Vec<i32>) -> ListArray {
        ListArray::new(
            Arc::new(Field::new_list_field(DataType::Int32, true)),
            OffsetBuffer::<i32>::from_lengths(vec![values.len()]),
            Arc::new(Int32Array::from(values)),
            None,
        )
    }

    fn eval(
        func: impl HigherOrderUDFImpl + 'static,
        list: ListArray,
        lambda_body: Expr,
    ) -> Result<Vec<Option<bool>>> {
        let schema = DFSchema::from_unqualified_fields(
            vec![Field::new("list", list.data_type().clone(), true)].into(),
            HashMap::new(),
        )?;
        let func = Arc::new(HigherOrderUDF::new_from_impl(func));
        let result = create_physical_expr(
            &Expr::HigherOrderFunction(HigherOrderFunction::new(
                func,
                vec![col("list"), lambda(["v"], lambda_body)],
            )),
            &schema,
            &ExecutionProps::new(),
            &PhysicalPlanningContext::default(),
        )?
        .evaluate(&RecordBatch::try_new(
            Arc::clone(schema.inner()),
            vec![Arc::new(list.clone()) as ArrayRef],
        )?)?
        .into_array(list.len())?;
        let Some(result) = result.as_any().downcast_ref::<BooleanArray>() else {
            return datafusion_common::exec_err!("expected a boolean result");
        };
        Ok(result.iter().collect())
    }

    fn v() -> Expr {
        Expr::LambdaVariable(LambdaVariable::new(
            "v".to_string(),
            Some(Arc::new(Field::new("v", DataType::Int32, true))),
        ))
    }

    #[test]
    fn constant_predicate() -> Result<()> {
        let null = lit(ScalarValue::Boolean(None));
        let cases = [
            (
                lit(true),
                [Some(true), Some(false), None, Some(true)],
                [Some(true), Some(true), None, Some(true)],
            ),
            (
                lit(false),
                [Some(false), Some(false), None, Some(false)],
                [Some(false), Some(true), None, Some(false)],
            ),
            (
                null,
                [None, Some(false), None, None],
                [None, Some(true), None, None],
            ),
        ];
        for (body, exists, forall) in cases {
            assert_eq!(
                eval(SparkArrayExists::new(), mixed_rows(), body.clone())?,
                exists
            );
            assert_eq!(eval(SparkArrayForall::new(), mixed_rows(), body)?, forall);
        }
        Ok(())
    }

    #[test]
    fn per_element_predicate() -> Result<()> {
        let body = v().gt(lit(1i32));
        assert_eq!(
            eval(SparkArrayExists::new(), mixed_rows(), body.clone())?,
            [Some(true), Some(false), None, Some(true)]
        );
        assert_eq!(
            eval(SparkArrayForall::new(), mixed_rows(), body)?,
            [Some(false), Some(true), None, None]
        );
        Ok(())
    }

    #[test]
    fn stops_before_an_element_that_raises() -> Result<()> {
        let body = (lit(10i32) / v()).gt(lit(1i32));
        assert_eq!(
            eval(
                SparkArrayExists::new(),
                single_row(vec![5, 0]),
                body.clone()
            )?,
            [Some(true)]
        );
        assert_eq!(
            eval(
                SparkArrayForall::new(),
                single_row(vec![20, 0]),
                body.clone()
            )?,
            [Some(false)]
        );
        assert!(eval(SparkArrayExists::new(), single_row(vec![20, 0]), body).is_err());
        Ok(())
    }
}
