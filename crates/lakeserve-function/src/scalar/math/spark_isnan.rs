use std::sync::Arc;

use datafusion::arrow::array::{Array, AsArray, BooleanArray};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::functions::math::nans::IsNanFunc;
use datafusion_common::{Result, ScalarValue, internal_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature,
};

#[derive(Debug, Default, PartialEq, Eq, Hash)]
pub struct SparkIsNan(IsNanFunc);

impl ScalarUDFImpl for SparkIsNan {
    fn name(&self) -> &str {
        "spark_isnan"
    }

    fn signature(&self) -> &Signature {
        self.0.signature()
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Boolean)
    }

    fn return_field_from_args(&self, _args: ReturnFieldArgs) -> Result<FieldRef> {
        Ok(Arc::new(Field::new(self.name(), DataType::Boolean, false)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        match self.0.invoke_with_args(args)? {
            ColumnarValue::Array(array) => {
                let values = array.as_boolean();
                match values.nulls() {
                    Some(valid) => Ok(ColumnarValue::Array(Arc::new(BooleanArray::new(
                        values.values() & valid.inner(),
                        None,
                    )))),
                    None => Ok(ColumnarValue::Array(array)),
                }
            }
            ColumnarValue::Scalar(ScalarValue::Boolean(value)) => Ok(ColumnarValue::Scalar(
                ScalarValue::Boolean(Some(value.unwrap_or(false))),
            )),
            _ => internal_err!("isnan returned a non-boolean result"),
        }
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::Float64Array;

    use super::*;

    #[test]
    fn nan_payload_in_a_null_slot_is_false() -> Result<()> {
        let column = Float64Array::new(
            vec![0.0, f64::NAN, f64::NAN, 0.0].into(),
            Some(vec![true, false, true, true].into()),
        );
        let result = SparkIsNan::default().invoke_with_args(ScalarFunctionArgs {
            args: vec![ColumnarValue::Array(Arc::new(column.slice(1, 3)))],
            arg_fields: vec![Arc::new(Field::new("x", DataType::Float64, true))],
            number_rows: 3,
            return_field: Arc::new(Field::new("n", DataType::Boolean, false)),
            config_options: Default::default(),
        })?;
        let ColumnarValue::Array(values) = result else {
            return internal_err!("expected a BooleanArray");
        };
        assert_eq!(
            values.as_boolean(),
            &BooleanArray::from(vec![false, true, false])
        );
        Ok(())
    }
}
