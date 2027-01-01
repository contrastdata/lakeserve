use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, Int32Array};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::Result;
use datafusion::logical_expr::function::{PartitionEvaluatorArgs, WindowUDFFieldArgs};
use datafusion::logical_expr::{PartitionEvaluator, Signature, Volatility, WindowUDFImpl};

/// `null_index(value)`: how many NULLs there are in a row up to and with this one.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct NullsInARow {
    signature: Signature,
}

impl Default for NullsInARow {
    fn default() -> Self {
        Self::new()
    }
}

impl NullsInARow {
    pub const NAME: &str = "null_index";

    pub fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl WindowUDFImpl for NullsInARow {
    fn name(&self) -> &str {
        Self::NAME
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn partition_evaluator(
        &self,
        _args: PartitionEvaluatorArgs,
    ) -> Result<Box<dyn PartitionEvaluator>> {
        Ok(Box::new(CountNulls))
    }

    fn field(&self, args: WindowUDFFieldArgs) -> Result<FieldRef> {
        Ok(Field::new(args.name(), DataType::Int32, false).into())
    }
}

#[derive(Debug)]
struct CountNulls;

impl PartitionEvaluator for CountNulls {
    fn evaluate_all(&mut self, values: &[ArrayRef], num_rows: usize) -> Result<ArrayRef> {
        // A column without a type has no null buffer.
        let nulls = values[0].logical_nulls();
        let mut count = 0;
        let counts = (0..num_rows).map(|row| {
            let is_null = nulls.as_ref().is_some_and(|nulls| nulls.is_null(row));
            count = if is_null { count + 1 } else { 0 };
            count
        });
        Ok(Arc::new(Int32Array::from_iter_values(counts)))
    }
}
