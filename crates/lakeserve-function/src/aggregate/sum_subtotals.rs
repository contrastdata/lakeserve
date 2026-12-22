//! The sum of the already widened, exact subtotals of a SUM. Each subtotal is
//! the single nullable state its accumulator merges. Adding them in that type
//! preserves the original decimal precision and wrapping arithmetic.

use std::sync::Arc;

use arrow::datatypes::{DataType, FieldRef};
use datafusion::functions_aggregate::sum::sum_udaf;
use datafusion_common::{Result, plan_err};
use datafusion_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion_expr::utils::AggregateOrderSensitivity;
use datafusion_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, GroupsAccumulator, Signature, Volatility,
};

/// Internal to the optimizer. Like plain SUM, the inputs determine both the
/// result and its type, with no per-query configuration in the function.
#[derive(Debug, Hash, PartialEq, Eq)]
pub struct SumSubtotals(Signature);

impl SumSubtotals {
    pub fn udaf() -> Arc<AggregateUDF> {
        Arc::new(
            AggregateUDF::from(Self(Signature::any(1, Volatility::Immutable)))
                .with_reuse_registration("lakeserve.sum_subtotals"),
        )
    }
}

impl AggregateUDFImpl for SumSubtotals {
    fn name(&self) -> &str {
        "sum_subtotals"
    }

    fn signature(&self) -> &Signature {
        &self.0
    }

    fn return_type(&self, inputs: &[DataType]) -> Result<DataType> {
        match inputs {
            [ty @ (DataType::Int64 | DataType::UInt64 | DataType::Decimal128(..))] => {
                Ok(ty.clone())
            }
            _ => plan_err!("sum_subtotals requires one exact sum"),
        }
    }

    fn order_sensitivity(&self) -> AggregateOrderSensitivity {
        AggregateOrderSensitivity::Insensitive
    }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        sum_udaf().accumulator(args)
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        sum_udaf().state_fields(args)
    }

    fn groups_accumulator_supported(&self, args: AccumulatorArgs) -> bool {
        sum_udaf().groups_accumulator_supported(args)
    }

    fn create_groups_accumulator(
        &self,
        args: AccumulatorArgs,
    ) -> Result<Box<dyn GroupsAccumulator>> {
        sum_udaf().create_groups_accumulator(args)
    }
}
