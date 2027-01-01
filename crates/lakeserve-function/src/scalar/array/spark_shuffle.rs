use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, ListArray, UInt32Array};
use datafusion::arrow::buffer::OffsetBuffer;
use datafusion::arrow::compute::take;
use datafusion::arrow::datatypes::{DataType, FieldRef};
use datafusion_common::{Result, ScalarValue, exec_err, plan_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use rand::{RngExt, rng};

use crate::scalar::math::mersenne_twister::MersenneTwister;

/// Spark's `shuffle`: the elements of an array in a random order, which a seed fixes to the order
/// that Spark gives in its first partition.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkShuffle {
    signature: Signature,
}

impl Default for SparkShuffle {
    fn default() -> Self {
        Self::new()
    }
}

impl SparkShuffle {
    pub fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Volatile),
        }
    }
}

impl ScalarUDFImpl for SparkShuffle {
    fn name(&self) -> &str {
        "shuffle"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        match arg_types {
            [array, ..] => Ok(array.clone()),
            [] => plan_err!("`shuffle` expects an array"),
        }
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        match args.arg_fields {
            [array, ..] => Ok(Arc::clone(array)),
            [] => plan_err!("`shuffle` expects an array"),
        }
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        match arg_types {
            [array @ (DataType::List(_) | DataType::Null)] => Ok(vec![array.clone()]),
            [array @ (DataType::List(_) | DataType::Null), seed]
                if seed.is_integer() || seed.is_null() =>
            {
                Ok(vec![array.clone(), DataType::Int64])
            }
            other => plan_err!("`shuffle` expects an array and an integer seed, got {other:?}"),
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let seed = match args.args.get(1) {
            None => rng().random(),
            Some(ColumnarValue::Scalar(ScalarValue::Int64(seed))) => {
                seed.unwrap_or_else(|| rng().random())
            }
            Some(other) => {
                return exec_err!(
                    "`shuffle` expects a constant seed, got {}",
                    other.data_type()
                );
            }
        };
        let Some(array) = args.args.first() else {
            return exec_err!("`shuffle` expects an array");
        };
        // Each row has an order of its own, also if all have the same array.
        let array = array.to_array(args.number_rows)?;
        if array.data_type().is_null() {
            return Ok(ColumnarValue::Array(array));
        }
        let lists = array.as_list::<i32>();
        Ok(ColumnarValue::Array(shuffle(
            lists,
            &mut MersenneTwister::new(seed),
        )?))
    }
}

fn shuffle(lists: &ListArray, random: &mut MersenneTwister) -> Result<ArrayRef> {
    let mut indices: Vec<u32> = Vec::with_capacity(lists.values().len());
    let mut lengths = Vec::with_capacity(lists.len());
    for (row, bounds) in lists.offsets().windows(2).enumerate() {
        let (first, length) = (bounds[0] as u32, (bounds[1] - bounds[0]) as usize);
        if lists.is_null(row) {
            lengths.push(0);
            continue;
        }
        let order = indices.len();
        for i in 0..length {
            let j = random.next_index(i as u32 + 1) as usize;
            indices.push(first + i as u32);
            indices.swap(order + i, order + j);
        }
        lengths.push(length);
    }
    let DataType::List(element) = lists.data_type() else {
        return exec_err!("`shuffle` expects an array, got {}", lists.data_type());
    };
    Ok(Arc::new(ListArray::try_new(
        Arc::clone(element),
        OffsetBuffer::from_lengths(lengths),
        take(lists.values(), &UInt32Array::from(indices), None)?,
        lists.nulls().cloned(),
    )?))
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::datatypes::Int32Type;

    use super::*;

    #[test]
    fn a_seed_gives_the_order_of_spark() -> Result<()> {
        let rows = (0..3).map(|_| Some((0..8).map(Some)));
        let lists = ListArray::from_iter_primitive::<Int32Type, _, _>(rows);
        let shuffled = shuffle(&lists, &mut MersenneTwister::new(7))?;
        let expected = [
            [6, 1, 4, 7, 3, 2, 0, 5],
            [7, 4, 0, 3, 1, 2, 5, 6],
            [2, 7, 5, 3, 6, 1, 0, 4],
        ];
        let expected = ListArray::from_iter_primitive::<Int32Type, _, _>(
            expected.map(|row| Some(row.map(Some))),
        );
        assert_eq!(shuffled.as_list::<i32>(), &expected);
        Ok(())
    }

    #[test]
    fn nulls_and_empty_arrays_stay() -> Result<()> {
        let lists = ListArray::from_iter_primitive::<Int32Type, _, _>([
            None,
            Some(vec![]),
            Some(vec![Some(5)]),
            None,
        ]);
        let shuffled = shuffle(&lists, &mut MersenneTwister::new(1))?;
        assert_eq!(shuffled.as_list::<i32>(), &lists);
        Ok(())
    }
}
