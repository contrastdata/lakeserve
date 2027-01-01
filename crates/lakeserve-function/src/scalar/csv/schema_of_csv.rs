use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, MapArray, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Fields};
use datafusion_common::{DataFusionError, Result, exec_err, plan_err};
use datafusion_expr::function::Hint;
use datafusion_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature};
use datafusion_expr_common::signature::Volatility;
use datafusion_functions::downcast_arg;
use datafusion_functions::utils::make_scalar_function;
use lakeserve_common::spec::{ARROW_MAP_KEY_FIELD_NAME, ARROW_MAP_VALUE_FIELD_NAME};

use crate::scalar::csv::csv_reader::{CsvFormat, Lines, Values};
use crate::scalar::csv::infer::{CsvType, InferOptions};
use crate::scalar::csv::options::{CsvFunction, options_of, reject_null_entries, validate_options};
use crate::scalar::text_format::TextOptions;

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkSchemaOfCsv {
    signature: Signature,
}

impl Default for SparkSchemaOfCsv {
    fn default() -> Self {
        Self::new()
    }
}

impl SparkSchemaOfCsv {
    pub const SCHEMA_OF_CSV_NAME: &'static str = "schema_of_csv";

    pub fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }

    fn validate_args_len<T>(args: &[T]) -> Result<()> {
        if args.is_empty() || args.len() > 2 {
            return plan_err!(
                "function `{}` expected 1 to 2 args but got {}",
                Self::SCHEMA_OF_CSV_NAME,
                args.len()
            );
        }
        Ok(())
    }

    fn validate_args_are_literal(cols: &[ColumnarValue]) -> Result<()> {
        if let Some(ColumnarValue::Array(_)) = cols.first() {
            return Err(DataFusionError::Execution(format!(
                "Expected a literal value for the first arg of `{}`, instead got a column",
                Self::SCHEMA_OF_CSV_NAME,
            )));
        }
        if let Some(ColumnarValue::Array(_)) = cols.get(1) {
            return Err(DataFusionError::Execution(format!(
                "Expected a literal value for the second arg of `{}`, instead got a column",
                Self::SCHEMA_OF_CSV_NAME,
            )));
        }
        Ok(())
    }

    fn validate_arg_types(arg_types: &[DataType]) -> Result<()> {
        fn is_valid_csv_arg(arg_type: &DataType) -> bool {
            matches!(
                arg_type,
                DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8 | DataType::Null
            )
        }

        fn validate_options_arg(arg_type: &DataType) -> Result<()> {
            match arg_type {
                DataType::Null => Ok(()),
                DataType::Map(map_field, _) => match map_field.data_type() {
                    DataType::Struct(fields) => {
                        let key = fields[0].clone();
                        let value = fields[1].clone();
                        if !key.data_type().is_string() || !value.data_type().is_string() {
                            return Err(DataFusionError::Plan(format!(
                                "For function `{}`, the options map keys/values should both be type string. Instead got key: {}, value: {}",
                                SparkSchemaOfCsv::SCHEMA_OF_CSV_NAME,
                                key.data_type(),
                                value.data_type(),
                            )));
                        }
                        Ok(())
                    }
                    _ => unreachable!(),
                },
                _ => plan_err!(
                    "For function `{}` found invalid options arg type: {:?}",
                    SparkSchemaOfCsv::SCHEMA_OF_CSV_NAME,
                    arg_type
                ),
            }
        }

        match arg_types {
            [arg_type] if is_valid_csv_arg(arg_type) => Ok(()),
            [csv_arg_type, options_arg_type] if is_valid_csv_arg(csv_arg_type) => {
                validate_options_arg(options_arg_type)
            }
            _ => plan_err!(
                "For function `{}` found invalid arg types: {:?}",
                Self::SCHEMA_OF_CSV_NAME,
                arg_types
            ),
        }
    }
}

impl ScalarUDFImpl for SparkSchemaOfCsv {
    fn name(&self) -> &str {
        Self::SCHEMA_OF_CSV_NAME
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        Self::validate_args_len(arg_types)?;
        Self::validate_arg_types(arg_types)?;
        let mut coerce_to = vec![DataType::Utf8];
        if arg_types.len() > 1 {
            coerce_to.push(DataType::Map(
                Arc::new(Field::new(
                    "entries",
                    DataType::Struct(Fields::from(vec![
                        Field::new(ARROW_MAP_KEY_FIELD_NAME, DataType::Utf8, false),
                        Field::new(ARROW_MAP_VALUE_FIELD_NAME, DataType::Utf8, true),
                    ])),
                    false,
                )),
                false,
            ));
        }
        Ok(coerce_to)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        Self::validate_args_len(&args.args)?;
        Self::validate_args_are_literal(&args.args)?;
        let hints = vec![Hint::AcceptsSingular, Hint::AcceptsSingular];
        make_scalar_function(schema_of_csv_inner, hints)(&args.args)
    }
}

fn schema_of_csv_inner(args: &[ArrayRef]) -> Result<ArrayRef> {
    SparkSchemaOfCsv::validate_args_len(args)?;
    let rows = downcast_arg!(&args[0], StringArray);
    let options = match args.get(1) {
        Some(map) => {
            let map = downcast_arg!(map, MapArray);
            // `schema_of_csv` takes only literal arguments, so it is always evaluated eagerly:
            // both checks run whatever the row is.
            reject_null_entries(map, CsvFunction::SchemaOf)?;
            options_of(Some(map))
        }
        None => TextOptions::default(),
    };
    validate_options(&options, CsvFunction::SchemaOf)?;
    if rows.is_empty() {
        return exec_err!("No value passed into input");
    }
    if rows.is_null(0) {
        return Ok(Arc::new(StringArray::new_null(1)));
    }
    let ddl = infer_csv_schema(rows, &options)?;
    Ok(Arc::new(StringArray::from(vec![ddl])))
}

/// The type of the values of the first row.
fn infer_csv_schema(rows: &StringArray, options: &TextOptions) -> Result<String> {
    let format = CsvFormat::try_new(options)?;
    // The time zone of a timestamp does not change its type.
    let types = InferOptions::try_new(options, "UTC")?;
    let mut lines = Lines::new(rows, false);
    let line = lines.first();
    let line = line.filter(|line| !line.is_empty() && !format.is_comment(line));
    if line.is_none() {
        return exec_err!("Parsed CSV record should not be null.");
    }
    let mut values = Values::new(&format, line, &mut lines);
    let (mut unquoted, mut fields) = (String::new(), vec![]);
    while let Some(text) = values.next(&mut unquoted) {
        let t = types.add(CsvType::Null, text, &format).ddl();
        fields.push(format!("_c{}: {t}", fields.len()));
    }
    Ok(format!("STRUCT<{}>", fields.join(", ")))
}
