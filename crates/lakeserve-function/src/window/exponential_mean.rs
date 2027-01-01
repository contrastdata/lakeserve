use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, Float64Array};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::cast::as_float64_array;
use datafusion::common::{Result, ScalarValue, plan_err};
use datafusion::logical_expr::function::{PartitionEvaluatorArgs, WindowUDFFieldArgs};
use datafusion::logical_expr::{PartitionEvaluator, Signature, Volatility, WindowUDFImpl};

use crate::aggregate::utils::get_scalar_value;

/// `ewm(value, alpha, ignore_na)`: the exponentially weighted mean of the DOUBLE values up to a
/// row, each of which weighs `1 - alpha` of the next. With `ignore_na`, NULLs are not counted as
/// places between the values.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct ExponentialMean {
    signature: Signature,
}

impl Default for ExponentialMean {
    fn default() -> Self {
        Self::new()
    }
}

impl ExponentialMean {
    pub const NAME: &str = "ewm";

    pub fn new() -> Self {
        Self {
            signature: Signature::exact(
                vec![DataType::Float64, DataType::Float64, DataType::Boolean],
                Volatility::Immutable,
            ),
        }
    }
}

impl WindowUDFImpl for ExponentialMean {
    fn name(&self) -> &str {
        Self::NAME
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn partition_evaluator(
        &self,
        args: PartitionEvaluatorArgs,
    ) -> Result<Box<dyn PartitionEvaluator>> {
        let constants = match args.input_exprs() {
            [_, alpha, ignore_nulls] => (get_scalar_value(alpha)?, get_scalar_value(ignore_nulls)?),
            _ => return plan_err!("{} takes three arguments", Self::NAME),
        };
        match constants {
            (ScalarValue::Float64(Some(alpha)), ScalarValue::Boolean(Some(ignore_nulls))) => {
                Ok(Box::new(Weights {
                    kept: 1.0 - alpha,
                    ignore_nulls,
                }))
            }
            _ => plan_err!("alpha and ignore_na of {} must be constants", Self::NAME),
        }
    }

    fn field(&self, args: WindowUDFFieldArgs) -> Result<FieldRef> {
        Ok(Field::new(args.name(), DataType::Float64, true).into())
    }
}

#[derive(Debug)]
struct Weights {
    /// How much of its weight a value keeps at the next place.
    kept: f64,
    ignore_nulls: bool,
}

impl PartitionEvaluator for Weights {
    fn evaluate_all(&mut self, values: &[ArrayRef], _num_rows: usize) -> Result<ArrayRef> {
        let values = as_float64_array(&values[0])?;
        let (mut sum, mut weight) = (0.0, 0.0);
        let means = values.iter().map(|value| {
            if value.is_some() || !self.ignore_nulls {
                sum *= self.kept;
                weight *= self.kept;
            }
            if let Some(value) = value {
                sum += value;
                weight += 1.0;
            }
            (weight != 0.0).then(|| sum / weight)
        });
        Ok(Arc::new(means.collect::<Float64Array>()))
    }
}
