use std::cmp::Ordering;
use std::sync::Arc;

use datafusion::arrow::array::{Array, AsArray, Int32Array};
use datafusion::arrow::datatypes::DataType;
use datafusion::arrow::row::{RowConverter, SortField};
use datafusion::common::{Result, plan_err};
use datafusion_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility};

/// `array_binary_search(array, value)`: the place, from 0, of a value in an array in ascending
/// order. The place `i` where a value that is not in it belongs is returned as `-i - 1`, as Java's
/// `Arrays.binarySearch` does.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct ArrayBinarySearch {
    signature: Signature,
}

impl Default for ArrayBinarySearch {
    fn default() -> Self {
        Self::new()
    }
}

impl ArrayBinarySearch {
    pub const NAME: &str = "array_binary_search";

    pub fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for ArrayBinarySearch {
    fn name(&self) -> &str {
        Self::NAME
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Int32)
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        match arg_types {
            [array @ DataType::List(element), _] => {
                Ok(vec![array.clone(), element.data_type().clone()])
            }
            _ => plan_err!("{} takes an array and a value", Self::NAME),
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let [lists, values] = arrays.as_slice() else {
            return plan_err!("{} takes an array and a value", Self::NAME);
        };
        let lists = lists.as_list::<i32>();
        let converter = RowConverter::new(vec![SortField::new(values.data_type().clone())])?;
        let elements = converter.convert_columns(&[Arc::clone(lists.values())])?;
        let sought = converter.convert_columns(&[Arc::clone(values)])?;
        let places = (0..lists.len()).map(|row| {
            if lists.is_null(row) || values.is_null(row) {
                return None;
            }
            let start = lists.value_offsets()[row] as usize;
            let (mut low, mut high) = (0, lists.value_length(row));
            while low < high {
                let middle = low + (high - low) / 2;
                match elements.row(start + middle as usize).cmp(&sought.row(row)) {
                    Ordering::Equal => return Some(middle),
                    Ordering::Less => low = middle + 1,
                    Ordering::Greater => high = middle,
                }
            }
            Some(-low - 1)
        });
        Ok(ColumnarValue::Array(Arc::new(
            places.collect::<Int32Array>(),
        )))
    }
}
