use std::sync::Arc;

use datafusion::arrow::array::{Array, new_empty_array};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::{DataFusionError, Result};
use datafusion::logical_expr::{ColumnarValue, ScalarUDFImpl, Signature, Volatility};
use datafusion_common::cast::{as_large_string_array, as_string_array, as_string_view_array};
use datafusion_common::{ScalarValue, internal_datafusion_err, internal_err};
use datafusion_expr::{Expr, ReturnFieldArgs, ScalarFunctionArgs, lit};
use lakeserve_common::error_condition::condition_message;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct RaiseError {
    signature: Signature,
}

impl Default for RaiseError {
    fn default() -> Self {
        Self::new()
    }
}

impl RaiseError {
    /// The same stateless implementation is available to planners and workers.
    pub fn udf() -> datafusion_expr::ScalarUDF {
        datafusion_expr::ScalarUDF::from(Self::new())
            .with_reuse_registration("lakeserve.raise_error")
    }

    pub fn new() -> Self {
        let texts = vec![DataType::Utf8, DataType::LargeUtf8, DataType::Utf8View];
        Self {
            signature: Signature::variadic(texts, Volatility::Immutable),
        }
    }

    /// Raises an error of one of Spark's conditions, with the values of the parameters in its
    /// text. The plan has their names rather than the text.
    pub fn condition(name: &str, parameters: &[(&str, &str)]) -> Expr {
        let parameters = parameters.iter().flat_map(|(name, value)| [*name, *value]);
        let arguments = std::iter::once(name).chain(parameters).map(lit);
        Self::udf().call(arguments.collect())
    }
}

fn raise_from_strings<'a>(
    mut iter: impl Iterator<Item = Option<&'a str>>,
) -> Result<ColumnarValue> {
    if let Some(message) = iter.find_map(|v| v) {
        Err(DataFusionError::Execution(message.to_string()))
    } else {
        internal_err!("raise_error expects a single UTF-8 string argument")
    }
}

/// The error of the arguments of [`RaiseError::condition`].
fn condition_error(arguments: &[ColumnarValue]) -> DataFusionError {
    let text = |argument: &ColumnarValue| match argument {
        ColumnarValue::Scalar(value) => value.try_as_str().flatten().map(str::to_string),
        ColumnarValue::Array(_) => None,
    };
    let texts = arguments.iter().map(text).collect::<Option<Vec<_>>>();
    let Some([name, parameters @ ..]) = texts.as_deref() else {
        return internal_datafusion_err!("raise_error needs constants for a condition");
    };
    let (parameters, _) = parameters.as_chunks::<2>();
    let parameters = parameters
        .iter()
        .map(|[name, value]| (name.as_str(), value.as_str()));
    DataFusionError::Execution(condition_message(name, &parameters.collect::<Vec<_>>()))
}

impl ScalarUDFImpl for RaiseError {
    fn name(&self) -> &str {
        "raise_error"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    /// Spark: `RaiseError.nullable = true`, unconditional.
    /// <https://github.com/apache/spark/blob/v4.2.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/misc.scala#L86>
    fn return_field_from_args(&self, _args: ReturnFieldArgs) -> Result<FieldRef> {
        Ok(Arc::new(Field::new(self.name(), DataType::Null, true)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        // Spark raises the error for a row. A filter can leave a batch without rows, for which
        // `assert_true` still evaluates this call.
        if args.number_rows == 0 {
            return Ok(ColumnarValue::Array(new_empty_array(args.return_type())));
        }
        let ScalarFunctionArgs { mut args, .. } = args;
        if args.len() > 1 {
            return Err(condition_error(&args));
        }
        let Some(arg) = args.pop() else {
            return internal_err!("raise_error needs a message");
        };
        match arg {
            ColumnarValue::Scalar(ScalarValue::Utf8(Some(message)))
            | ColumnarValue::Scalar(ScalarValue::LargeUtf8(Some(message)))
            | ColumnarValue::Scalar(ScalarValue::Utf8View(Some(message))) => {
                Err(DataFusionError::Execution(message))
            }
            ColumnarValue::Array(array) => match array.data_type() {
                DataType::Utf8 => raise_from_strings(as_string_array(array.as_ref())?.iter()),
                DataType::LargeUtf8 => {
                    raise_from_strings(as_large_string_array(array.as_ref())?.iter())
                }
                DataType::Utf8View => {
                    raise_from_strings(as_string_view_array(array.as_ref())?.iter())
                }
                _ => internal_err!("raise_error expects a single UTF-8 string argument"),
            },
            _ => internal_err!("raise_error expects a single UTF-8 string argument"),
        }
    }
}
