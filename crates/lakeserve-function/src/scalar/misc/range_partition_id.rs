use std::sync::Arc;

use arrow::array::{Array, ArrayRef, Int32Array};
use arrow::datatypes::DataType;
use datafusion_common::cast::{as_binary_array, as_list_array};
use datafusion_common::{Result, ScalarValue, exec_err};
use datafusion_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility};

use crate::range_keys::range_keys;

/// `range_partition_id(bounds, orders, key, ...)`: the number of the first range whose upper bound
/// is not below the keys, given the bounds that
/// [`range_bounds`](crate::aggregate::range_bounds::RangeBounds) found.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct RangePartitionId {
    signature: Signature,
}

impl Default for RangePartitionId {
    fn default() -> Self {
        Self::new()
    }
}

impl RangePartitionId {
    pub fn new() -> Self {
        Self {
            signature: Signature::variadic_any(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for RangePartitionId {
    fn name(&self) -> &str {
        "range_partition_id"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Int32)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [bounds, ColumnarValue::Scalar(orders), keys @ ..] = args.args.as_slice() else {
            return exec_err!("range_partition_id takes bounds, sort orders and keys");
        };
        let keys = keys
            .iter()
            .map(|key| key.to_array(args.number_rows))
            .collect::<Result<Vec<_>>>()?;
        let keys = range_keys(orders, &keys)?;
        let partitions: Int32Array = match bounds {
            // All rows have the same bounds.
            ColumnarValue::Scalar(ScalarValue::List(bounds)) if bounds.is_valid(0) => {
                let bounds = bounds.value(0);
                let bounds = as_binary_array(&bounds)?;
                let bounds: Vec<&[u8]> = bounds.iter().flatten().collect();
                let partitions = keys.iter().flatten();
                partitions.map(|key| partition(&bounds, key)).collect()
            }
            bounds => {
                let bounds = bounds.to_array(args.number_rows)?;
                let bounds = as_list_array(&bounds)?;
                let partitions = bounds.iter().zip(keys.iter().flatten());
                partitions
                    .map(|(bounds, key)| {
                        let Some(bounds) = bounds else {
                            return Ok(Some(0));
                        };
                        let bounds: Vec<&[u8]> =
                            as_binary_array(&bounds)?.iter().flatten().collect();
                        Ok(partition(&bounds, key))
                    })
                    .collect::<Result<_>>()?
            }
        };
        Ok(ColumnarValue::Array(Arc::new(partitions) as ArrayRef))
    }
}

fn partition(bounds: &[&[u8]], key: &[u8]) -> Option<i32> {
    i32::try_from(bounds.partition_point(|bound| *bound < key)).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_range_has_its_upper_bound() {
        let bounds: [&[u8]; 2] = [b"b", b"d"];
        let keys: [&[u8]; 5] = [b"a", b"b", b"c", b"d", b"e"];
        let partitions: Vec<_> = keys.iter().map(|key| partition(&bounds, key)).collect();
        assert_eq!(partitions, [0, 0, 1, 1, 2].map(Some));
    }
}
