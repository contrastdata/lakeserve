//! `percentile(value, percentage, frequency)`, where each row has its value `frequency` times.

use datafusion::arrow::array::{Array, ArrayRef};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::HashMap;
use datafusion::error::Result;
use datafusion::logical_expr::Accumulator;
use datafusion_common::cast::as_int64_array;
use datafusion_common::{DataFusionError, ScalarValue, exec_datafusion_err, exec_err};

use super::{PercentileValue, Percentiles, for_each_state, list_item, state_one, value_array};

/// The field of the state after that of the values: how often each of them occurs.
pub(super) fn frequencies_state_field() -> FieldRef {
    Field::new(
        "frequencies",
        DataType::List(list_item(DataType::Int64)),
        true,
    )
    .into()
}

/// The exact percentiles of the values of one group or window frame, each with its frequency.
#[derive(Debug)]
pub(super) struct WeightedPercentileAccumulator<V> {
    /// How many rows have a value and a frequency.
    rows: HashMap<(V, i64), i64>,
    percentiles: Percentiles,
    /// The type of the result, or of its items for many percentiles.
    data_type: DataType,
    /// Whether rows with the same value and frequency count once.
    distinct: bool,
}

impl<V: PercentileValue> WeightedPercentileAccumulator<V> {
    pub(super) fn new(percentiles: Percentiles, data_type: DataType, distinct: bool) -> Self {
        Self {
            rows: HashMap::new(),
            percentiles,
            data_type,
            distinct,
        }
    }

    /// Adds `count` rows with a value and a frequency, or removes them if it is negative.
    fn add(&mut self, mut value: V, frequency: i64, count: i64) {
        if self.distinct {
            value.normalize();
        }
        let key = (value, frequency);
        match self.rows.get_mut(&key) {
            Some(rows) if *rows + count == 0 => {
                self.rows.remove(&key);
            }
            Some(rows) => *rows += count,
            None => {
                self.rows.insert(key, count);
            }
        }
    }

    /// Adds the rows of the input, or removes them if `count` is -1.
    fn add_input(&mut self, values: &[ArrayRef], count: i64) -> Result<()> {
        let [input, _, frequencies] = values else {
            return exec_err!("percentile() with a frequency takes three arguments");
        };
        let input = V::from_input(input, &self.data_type)?;
        let input = value_array::<V>(&input)?;
        let frequencies = cast(frequencies, &DataType::Int64)?;
        let frequencies = as_int64_array(&frequencies)?;
        for row in 0..input.len() {
            if input.is_null(row) || frequencies.is_null(row) {
                continue;
            }
            match frequencies.value(row) {
                0 => {}
                frequency if frequency < 0 => {
                    return exec_err!(
                        "[NEGATIVE_VALUES_IN_FREQUENCY_EXPRESSION] Found the negative value {frequency} in the frequency of percentile(), but expected a positive integral value."
                    );
                }
                frequency => self.add(V::get(input, row), frequency, count),
            }
        }
        Ok(())
    }

    /// Each value with how often it occurs, in no order.
    fn frequencies(&self) -> Result<Vec<(V, i64)>> {
        let frequencies = self.rows.iter().map(|((value, frequency), rows)| {
            let frequency = if self.distinct {
                Some(*frequency)
            } else {
                frequency.checked_mul(*rows)
            };
            frequency
                .map(|frequency| (value.clone(), frequency))
                .ok_or_else(too_frequent)
        });
        frequencies.collect()
    }
}

fn too_frequent() -> DataFusionError {
    exec_datafusion_err!(
        "[ARITHMETIC_OVERFLOW] the frequencies of percentile() add up to more than a BIGINT"
    )
}

impl<V: PercentileValue> Accumulator for WeightedPercentileAccumulator<V> {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        self.add_input(values, 1)
    }

    fn retract_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        self.add_input(values, -1)
    }

    fn supports_retract_batch(&self) -> bool {
        true
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        let mut values = self.frequencies()?;
        values.sort_unstable_by(|(left, _), (right, _)| left.compare(right));
        // The number of values up to and including each.
        let mut len = 0_i64;
        let ends = values.iter().map(|(_, frequency)| {
            len = len.checked_add(*frequency).ok_or_else(too_frequent)?;
            Ok(len as usize)
        });
        let ends = ends.collect::<Result<Vec<_>>>()?;
        let has_values = std::iter::once(!values.is_empty());
        let results = self.percentiles.as_slice().iter().map(|&percentile| {
            let len = *ends.last()?;
            let value_at = |rank| &values[ends.partition_point(|&end| end <= rank)].0;
            Some(V::at(len, value_at, percentile))
        });
        let results = results.collect();
        let results = self
            .percentiles
            .results(results, has_values, &self.data_type)?;
        ScalarValue::try_from_array(&results, 0)
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let (values, frequencies): (Vec<V>, Vec<i64>) = self.frequencies()?.into_iter().unzip();
        let mut state = state_one(values)?;
        state.extend(state_one(frequencies)?);
        Ok(state)
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let mut values = Vec::new();
        for_each_state(states, |_, value: V| values.push(value))?;
        let mut frequencies = Vec::with_capacity(values.len());
        for_each_state(&states[1..], |_, frequency: i64| {
            frequencies.push(frequency)
        })?;
        if values.len() != frequencies.len() {
            return exec_err!("percentile() has a state with a value without a frequency");
        }
        for (value, frequency) in values.into_iter().zip(frequencies) {
            self.add(value, frequency, 1);
        }
        Ok(())
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self)
            + self.rows.capacity() * std::mem::size_of::<((V, i64), i64)>()
            + V::heap_size_of(self.rows.keys().map(|(value, _)| value))
            + self.percentiles.heap_size()
    }
}
