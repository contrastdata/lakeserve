use std::sync::{Arc, LazyLock};

use datafusion::arrow::compute::kernels::numeric::neg;
use datafusion::arrow::datatypes::DataType;
use datafusion::arrow::error::ArrowError;
use datafusion_common::config::ConfigOptions;
use datafusion_common::{Result, ScalarValue};
use datafusion_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature};
use datafusion_spark::function::math::negative::SparkNegative as DataFusionNegative;

use crate::error::arithmetic_overflow_err;

/// `ConfigOptions` snapshots with `execution.enable_ansi_mode` pinned. Negation
/// only reads the ANSI flag, so the two possible snapshots are built once and
/// shared process-wide; each batch clones an `Arc` instead of deep-cloning the
/// session config.
static ANSI_CONFIG: LazyLock<Arc<ConfigOptions>> = LazyLock::new(|| make_config(true));
static NON_ANSI_CONFIG: LazyLock<Arc<ConfigOptions>> = LazyLock::new(|| make_config(false));

fn make_config(ansi_mode: bool) -> Arc<ConfigOptions> {
    let mut config = ConfigOptions::default();
    config.execution.enable_ansi_mode = ansi_mode;
    Arc::new(config)
}

/// Spark unary minus / `negative(x)` that honors `spark.sql.ansi.enabled`.
///
/// The ANSI flag is captured at planning time (via the constructor) and
/// serialized through the physical codec, so the value the client requested
/// reaches every worker. DataFusion's session-level `execution.enable_ansi_mode`
/// only reflects the coordinator's context.
///
/// Name, signature, return type, and the negate kernel are delegated to upstream
/// `datafusion_spark::SparkNegative` (its free `spark_negative` helper is private),
/// which is handed the matching pinned-ANSI [`ConfigOptions`] snapshot per batch.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkNegative {
    inner: DataFusionNegative,
    ansi_mode: bool,
}

impl Default for SparkNegative {
    fn default() -> Self {
        Self::new(false)
    }
}

impl SparkNegative {
    pub fn new(ansi_mode: bool) -> Self {
        Self {
            inner: DataFusionNegative::new(),
            ansi_mode,
        }
    }

    pub fn ansi_mode(&self) -> bool {
        self.ansi_mode
    }
}

impl ScalarUDFImpl for SparkNegative {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn signature(&self) -> &Signature {
        self.inner.signature()
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        self.inner.return_type(arg_types)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        // Arrow preserves precision and scale when negating a decimal array.
        if let [ColumnarValue::Array(array)] = args.args.as_slice()
            && array.data_type().is_decimal()
        {
            return Ok(ColumnarValue::Array(neg(array)?));
        }
        if self.ansi_mode
            && let [value] = args.args.as_slice()
            && value.data_type().is_signed_integer()
        {
            return checked_negate(value);
        }
        let config_options = if self.ansi_mode {
            Arc::clone(&ANSI_CONFIG)
        } else {
            Arc::clone(&NON_ANSI_CONFIG)
        };
        let args = ScalarFunctionArgs {
            config_options,
            ..args
        };
        self.inner.invoke_with_args(args)
    }
}

/// `-value` of an integer, which raises Spark's overflow error for the minimum value.
fn checked_negate(value: &ColumnarValue) -> Result<ColumnarValue> {
    let negated = match value {
        ColumnarValue::Array(array) => neg(array),
        ColumnarValue::Scalar(scalar) => neg(&scalar.to_array()?),
    }
    .map_err(|error| match error {
        ArrowError::ArithmeticOverflow(_) => arithmetic_overflow_err(&value.data_type(), None),
        error => error.into(),
    })?;
    Ok(match value {
        ColumnarValue::Array(_) => ColumnarValue::Array(negated),
        ColumnarValue::Scalar(_) => {
            ColumnarValue::Scalar(ScalarValue::try_from_array(&negated, 0)?)
        }
    })
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{Array, Int8Array};
    use datafusion::arrow::datatypes::Field;
    use datafusion_common::{DataFusionError, internal_err};

    use super::*;

    fn negate(ansi_mode: bool, value: ColumnarValue) -> Result<ColumnarValue> {
        let data_type = value.data_type();
        SparkNegative::new(ansi_mode).invoke_with_args(ScalarFunctionArgs {
            number_rows: 2,
            arg_fields: vec![Arc::new(Field::new("value", data_type.clone(), true))],
            args: vec![value],
            return_field: Arc::new(Field::new("result", data_type, true)),
            config_options: Arc::new(ConfigOptions::default()),
        })
    }

    #[test]
    fn negating_the_minimum_integer_raises_in_ansi_mode_and_wraps_otherwise() -> Result<()> {
        let minimum =
            || ColumnarValue::Array(Arc::new(Int8Array::from(vec![Some(1), Some(i8::MIN)])));
        match negate(true, minimum()) {
            Err(DataFusionError::ArrowError(error, _)) => assert_eq!(
                error.to_string(),
                "Arithmetic overflow: [ARITHMETIC_OVERFLOW] byte overflow. If necessary set \
                 \"spark.sql.ansi.enabled\" to \"false\" to bypass this error. SQLSTATE: 22003"
            ),
            other => return internal_err!("unexpected result {other:?}"),
        }
        let ColumnarValue::Array(wrapped) = negate(false, minimum())? else {
            return internal_err!("expected an array");
        };
        assert_eq!(
            wrapped.as_ref(),
            &Int8Array::from(vec![Some(-1), Some(i8::MIN)]) as &dyn Array
        );
        let ColumnarValue::Scalar(negated) = negate(
            true,
            ColumnarValue::Scalar(ScalarValue::Int64(Some(i64::MAX))),
        )?
        else {
            return internal_err!("expected a scalar");
        };
        assert_eq!(negated, ScalarValue::Int64(Some(-i64::MAX)));
        Ok(())
    }
}
