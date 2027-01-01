use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, MapArray, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Fields};
use datafusion_common::{DataFusionError, Result, exec_err, plan_err};
use datafusion_expr::function::Hint;
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature,
};
use datafusion_expr_common::signature::Volatility;
use datafusion_functions::downcast_arg;
use datafusion_functions::utils::make_scalar_function;

use crate::scalar::json::infer::{InferError, InferOptions};
use crate::scalar::json::json_reader::{Scanner, Syntax};
use crate::scalar::text_format::TextOptions;
use crate::schema_inference::InferredType;

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkSchemaOfJson {
    signature: Signature,
}

impl Default for SparkSchemaOfJson {
    fn default() -> Self {
        Self::new()
    }
}

impl SparkSchemaOfJson {
    pub const SCHEMA_OF_JSON_NAME: &'static str = "schema_of_json";

    pub fn new() -> Self {
        SparkSchemaOfJson {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }

    fn validate_args_len<T>(args: &[T]) -> Result<()> {
        if args.is_empty() || args.len() > 2 {
            return plan_err!(
                "function `{}` expected 1 to 2 args but got {}",
                Self::SCHEMA_OF_JSON_NAME,
                args.len()
            );
        };
        Ok(())
    }

    fn validate_args_are_literal(cols: &[ColumnarValue]) -> Result<()> {
        if let Some(ColumnarValue::Array(_)) = cols.first() {
            return Err(DataFusionError::Execution(format!(
                "Expected a literal value for the first arg of `{}`, instead got a column",
                Self::SCHEMA_OF_JSON_NAME,
            )));
        }
        if let Some(ColumnarValue::Array(_)) = cols.get(1) {
            return Err(DataFusionError::Execution(format!(
                "Expected a literal value for the second arg of `{}`, instead got a column",
                Self::SCHEMA_OF_JSON_NAME,
            )));
        }
        Ok(())
    }

    fn validate_arg_types(arg_types: &[DataType]) -> Result<()> {
        match arg_types {
            [DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8] => Ok(()),
            [
                DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8,
                DataType::Map(map_field, _),
            ] => match map_field.data_type() {
                DataType::Struct(fields) => {
                    let key = fields[0].clone();
                    let value = fields[1].clone();
                    if !key.data_type().is_string() || !value.data_type().is_string() {
                        return Err(DataFusionError::Plan(format!(
                            "For function `{}`, the options map keys/values should both be type string. Instead got key: {}, value: {}",
                            Self::SCHEMA_OF_JSON_NAME,
                            key.data_type(),
                            value.data_type(),
                        )));
                    }
                    Ok(())
                }
                _ => unreachable!(),
            },
            _ => plan_err!(
                "For function `{:?}` found invalid arg types: {:?}",
                Self::SCHEMA_OF_JSON_NAME,
                arg_types
            ),
        }
    }
}

impl ScalarUDFImpl for SparkSchemaOfJson {
    fn name(&self) -> &str {
        Self::SCHEMA_OF_JSON_NAME
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }

    fn return_field_from_args(&self, _args: ReturnFieldArgs) -> Result<FieldRef> {
        // `schema_of_json` only accepts a foldable, non-null input and always
        // produces a DDL string, so the result is never null. Spark marks the
        // output of a successful foldable call as non-nullable.
        Ok(Arc::new(Field::new(self.name(), DataType::Utf8, false)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        // Arity is validated in `coerce_types` (planning) and defensively in
        // `schema_of_json_inner` (execution), so no arg-count check here.
        Self::validate_args_are_literal(&args.args)?;
        let hints = vec![Hint::AcceptsSingular, Hint::AcceptsSingular];
        make_scalar_function(schema_of_json_inner, hints)(&args.args)
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        Self::validate_args_len(arg_types)?;
        Self::validate_arg_types(arg_types)?;
        let mut coerce_to = vec![DataType::Utf8];
        if arg_types.len() > 1 {
            // Force map<k,v> → map<Utf8, Utf8>
            coerce_to.push(DataType::Map(
                Arc::new(Field::new(
                    "entries",
                    DataType::Struct(Fields::from(vec![
                        Field::new("key", DataType::Utf8, false),
                        Field::new("value", DataType::Utf8, true),
                    ])),
                    false,
                )),
                false,
            ));
        }
        // utf8, optional<map>
        Ok(coerce_to)
    }
}

fn schema_of_json_inner(args: &[ArrayRef]) -> Result<ArrayRef> {
    SparkSchemaOfJson::validate_args_len(args)?;
    let rows = downcast_arg!(&args[0], StringArray);
    let options = match args.get(1) {
        Some(options) => Some(downcast_arg!(options, MapArray)),
        None => None,
    };
    let options = TextOptions::from_map(options);
    let syntax = Syntax::try_new(&options)?;
    // Whether a text is a timestamp does not depend on the time zone of those without one.
    let options = InferOptions::try_new(&options, "UTC")?;
    if rows.is_empty() {
        return exec_err!("No value passed into input");
    }
    if rows.is_null(0) {
        // Spark rejects a null `json` argument with a DATATYPE_MISMATCH at
        // analysis time, since the input must be a foldable, non-null value.
        return plan_err!(
            "For function `{}`, the json must not be null",
            SparkSchemaOfJson::SCHEMA_OF_JSON_NAME
        );
    }
    let type_ddl = infer_json_schema_type(rows.value(0), syntax, &options)?;
    Ok(Arc::new(StringArray::from(vec![type_ddl])))
}

fn infer_json_schema_type(text: &str, syntax: Syntax, options: &InferOptions) -> Result<String> {
    if text.trim().is_empty() {
        return Ok("STRING".to_string());
    }
    let mut json = Scanner::new(text, syntax);
    // Content after the first JSON value is ignored, matching Spark.
    let inferred = json.value().map_err(InferError::from);
    let inferred = inferred
        .and_then(|token| options.infer(&mut json, token))
        .map_err(|error| error.of_function(&json, SparkSchemaOfJson::SCHEMA_OF_JSON_NAME))?;
    // Mirror Spark's `SchemaOfJsonEvaluator.evaluate`: structs and arrays of
    // structs fall back to an empty struct when fully canonicalized away,
    // and everything else falls back to a string.
    let empty = match &inferred {
        InferredType::Struct(_) => "STRUCT<>",
        InferredType::Array(element) if matches!(**element, InferredType::Struct(_)) => {
            "ARRAY<STRUCT<>>"
        }
        _ => "STRING",
    };
    Ok(options.ddl(&inferred).unwrap_or_else(|| empty.to_string()))
}
