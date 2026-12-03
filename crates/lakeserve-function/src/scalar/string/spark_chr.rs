use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion_common::cast::as_int64_array;
use datafusion_common::{Result, exec_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};

use crate::functions_utils::make_scalar_function;

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkChr {
    signature: Signature,
}

impl Default for SparkChr {
    fn default() -> Self {
        Self::new()
    }
}

impl SparkChr {
    pub fn new() -> Self {
        Self {
            signature: Signature::exact(vec![DataType::Int64], Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for SparkChr {
    fn name(&self) -> &str {
        "spark_chr"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let nullable = args.arg_fields.iter().any(|field| field.is_nullable());
        Ok(Arc::new(Field::new(self.name(), DataType::Utf8, nullable)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if args.args.len() != 1 {
            return exec_err!(
                "`chr` function requires 1 argument, got {}",
                args.args.len()
            );
        }
        make_scalar_function(chr, vec![])(&args.args)
    }
}

fn chr(args: &[ArrayRef]) -> Result<ArrayRef> {
    let values = as_int64_array(&args[0])?;
    let result = values
        .iter()
        .map(|value| {
            value.map(|value| {
                if value < 0 {
                    String::new()
                } else {
                    char::from((value & 0xff) as u8).to_string()
                }
            })
        })
        .collect::<StringArray>();
    Ok(Arc::new(result))
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::Int64Array;
    use datafusion_common::ScalarValue;
    use datafusion_common::cast::as_string_array;
    use datafusion_expr::ScalarUDF;
    use datafusion_expr::type_coercion::functions::fields_with_udf;

    use super::*;

    const CASES: &[(Option<i64>, Option<&str>)] = &[
        (None, None),
        (Some(i64::MIN), Some("")),
        (Some(-256), Some("")),
        (Some(-1), Some("")),
        (Some(0), Some("\0")),
        (Some(65), Some("A")),
        (Some(127), Some("\u{7f}")),
        (Some(128), Some("\u{80}")),
        (Some(149), Some("\u{95}")),
        (Some(255), Some("\u{ff}")),
        (Some(256), Some("\0")),
        (Some(257), Some("\u{1}")),
        (Some(8232), Some("(")),
        (Some(2_147_483_648), Some("\0")),
        (Some(4_294_967_297), Some("\u{1}")),
        (Some(9_007_199_254_740_993), Some("\u{1}")),
        (Some(i64::MAX), Some("\u{ff}")),
    ];

    fn invoke(input: ColumnarValue, number_rows: usize) -> Result<ColumnarValue> {
        let udf = SparkChr::new();
        let arg_field = Arc::new(Field::new("input", input.data_type(), true));
        let return_field = udf.return_field_from_args(ReturnFieldArgs {
            arg_fields: std::slice::from_ref(&arg_field),
            scalar_arguments: &[],
        })?;
        udf.invoke_with_args(ScalarFunctionArgs {
            args: vec![input],
            arg_fields: vec![arg_field],
            return_field,
            number_rows,
            config_options: Default::default(),
        })
    }

    #[test]
    fn scalar_boundaries_and_null() -> Result<()> {
        for &(input, expected) in CASES {
            let result = invoke(ColumnarValue::Scalar(ScalarValue::Int64(input)), 1)?;
            let ColumnarValue::Scalar(result) = result else {
                return exec_err!("expected a scalar result");
            };
            assert_eq!(
                result,
                ScalarValue::Utf8(expected.map(str::to_owned)),
                "chr({input:?})"
            );
        }
        Ok(())
    }

    #[test]
    fn array_boundaries_and_null() -> Result<()> {
        let input = Int64Array::from_iter(CASES.iter().map(|&(input, _)| input));
        let result = invoke(ColumnarValue::Array(Arc::new(input)), CASES.len())?;
        let ColumnarValue::Array(result) = result else {
            return exec_err!("expected an array result");
        };
        let expected = StringArray::from_iter(CASES.iter().map(|&(_, expected)| expected));
        assert_eq!(as_string_array(&result)?, &expected);
        Ok(())
    }

    #[test]
    fn coerces_integer_inputs_to_int64() -> Result<()> {
        let udf = ScalarUDF::from(SparkChr::default());
        for data_type in [
            DataType::Int8,
            DataType::Int16,
            DataType::Int32,
            DataType::Int64,
            DataType::Null,
        ] {
            let fields = fields_with_udf(&[Arc::new(Field::new("input", data_type, true))], &udf)?;
            assert_eq!(fields[0].data_type(), &DataType::Int64);
        }
        Ok(())
    }

    #[test]
    fn preserves_input_nullability() -> Result<()> {
        let udf = SparkChr::default();
        for nullable in [false, true] {
            let field = udf.return_field_from_args(ReturnFieldArgs {
                arg_fields: &[Arc::new(Field::new("input", DataType::Int64, nullable))],
                scalar_arguments: &[],
            })?;
            assert_eq!(field.data_type(), &DataType::Utf8);
            assert_eq!(field.is_nullable(), nullable);
        }
        Ok(())
    }
}
