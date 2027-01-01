use std::collections::HashMap;
use std::mem::size_of;
use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, Int64Array, ListArray};
use datafusion::arrow::buffer::OffsetBuffer;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Int64Type};
use datafusion::arrow::row::{RowConverter, SortField};
use datafusion::common::{Result, ScalarValue, exec_err, plan_err};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::utils::AggregateOrderSensitivity;
use datafusion::logical_expr::{Accumulator, AggregateUDFImpl, Signature, Volatility};

use crate::aggregate::utils::get_scalar_value;

/// `pandas_mode(value, dropna)`: every value that is as frequent as the most frequent one, in
/// ascending order. With `dropna`, a constant, NULLs are not counted.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct MostFrequentValues {
    signature: Signature,
}

impl Default for MostFrequentValues {
    fn default() -> Self {
        Self::new()
    }
}

impl MostFrequentValues {
    pub const NAME: &str = "pandas_mode";

    pub fn new() -> Self {
        Self {
            signature: Signature::any(2, Volatility::Immutable),
        }
    }
}

fn list_type(value_type: &DataType) -> DataType {
    DataType::List(Arc::new(Field::new_list_field(value_type.clone(), true)))
}

impl AggregateUDFImpl for MostFrequentValues {
    fn name(&self) -> &str {
        Self::NAME
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn order_sensitivity(&self) -> AggregateOrderSensitivity {
        AggregateOrderSensitivity::Insensitive
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        match arg_types {
            [value, _] => Ok(list_type(value)),
            _ => plan_err!("{} takes a value and whether to drop NULLs", Self::NAME),
        }
    }

    fn is_nullable(&self) -> bool {
        false
    }

    fn default_value(&self, data_type: &DataType) -> Result<ScalarValue> {
        match data_type {
            DataType::List(field) => Ok(ScalarValue::List(ScalarValue::new_list_nullable(
                &[],
                field.data_type(),
            ))),
            _ => plan_err!("{} returns an array, not {data_type}", Self::NAME),
        }
    }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let [value, drop_nulls] = args.exprs else {
            return plan_err!("{} takes a value and whether to drop NULLs", Self::NAME);
        };
        let ScalarValue::Boolean(Some(drop_nulls)) = get_scalar_value(drop_nulls)? else {
            return plan_err!("whether {} drops NULLs must be a constant", Self::NAME);
        };
        let value_type = value.data_type(args.schema)?;
        Ok(Box::new(Frequencies {
            converter: RowConverter::new(vec![SortField::new(value_type)])?,
            counts: HashMap::new(),
            key_bytes: 0,
            drop_nulls,
        }))
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        let value_type = args.input_fields[0].data_type();
        Ok(vec![
            Field::new("values", list_type(value_type), true).into(),
            Field::new("frequencies", list_type(&DataType::Int64), true).into(),
        ])
    }
}

/// How often each value occurs, by its bytes in Arrow's row format, which sort as the values do.
#[derive(Debug)]
struct Frequencies {
    converter: RowConverter,
    counts: HashMap<Vec<u8>, i64>,
    key_bytes: usize,
    drop_nulls: bool,
}

impl Frequencies {
    fn add(&mut self, values: &ArrayRef, frequency: impl Fn(usize) -> i64) -> Result<()> {
        let rows = self.converter.convert_columns(&[Arc::clone(values)])?;
        for (index, row) in rows.iter().enumerate() {
            if self.drop_nulls && values.is_null(index) {
                continue;
            }
            let key: &[u8] = row.as_ref();
            match self.counts.get_mut(key) {
                Some(count) => *count += frequency(index),
                None => {
                    self.key_bytes += key.len();
                    self.counts.insert(key.to_vec(), frequency(index));
                }
            }
        }
        Ok(())
    }

    /// An array of the values of `keys`.
    fn list_of(&self, keys: &[&Vec<u8>]) -> Result<ScalarValue> {
        let parser = self.converter.parser();
        let rows = keys.iter().map(|key| parser.parse(key));
        let columns = self.converter.convert_rows(rows)?;
        match columns.into_iter().next() {
            Some(values) => Ok(list_value(values)),
            None => exec_err!("no values"),
        }
    }
}

fn list_value(values: ArrayRef) -> ScalarValue {
    ScalarValue::List(Arc::new(ListArray::new(
        Arc::new(Field::new_list_field(values.data_type().clone(), true)),
        OffsetBuffer::from_lengths([values.len()]),
        values,
        None,
    )))
}

impl Accumulator for Frequencies {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        self.add(&values[0], |_| 1)
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let (values, frequencies) = (states[0].as_list::<i32>(), states[1].as_list::<i32>());
        for (values, frequencies) in values.iter().zip(frequencies.iter()) {
            if let (Some(values), Some(frequencies)) = (values, frequencies) {
                let frequencies = frequencies.as_primitive::<Int64Type>();
                self.add(&values, |index| frequencies.value(index))?;
            }
        }
        Ok(())
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let (keys, counts): (Vec<_>, Vec<_>) = self.counts.iter().unzip();
        Ok(vec![
            self.list_of(&keys)?,
            list_value(Arc::new(Int64Array::from_iter_values(
                counts.into_iter().copied(),
            ))),
        ])
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        let greatest = self.counts.values().max().copied().unwrap_or(0);
        let mut keys = (self.counts.iter())
            .filter(|(_, count)| **count == greatest)
            .map(|(key, _)| key)
            .collect::<Vec<_>>();
        keys.sort_unstable();
        self.list_of(&keys)
    }

    fn size(&self) -> usize {
        size_of::<Self>()
            + self.converter.size()
            + self.key_bytes
            + self.counts.capacity() * size_of::<(Vec<u8>, i64)>()
    }
}
