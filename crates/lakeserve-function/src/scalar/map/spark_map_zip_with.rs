//! Spark's `map_zip_with(left, right, (k, v1, v2) -> ...)`: a map of every key of either map, the
//! keys of `left` first in their order and then those only in `right`, to the lambda over the key
//! and its values in both maps (NULL where a map lacks it); NULL if either map is NULL.
//! <https://github.com/apache/spark/blob/v4.1.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/higherOrderFunctions.scala>

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, MapArray, StructArray, UInt32Builder, new_empty_array,
};
use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer};
use datafusion::arrow::compute::{interleave, take, take_arrays};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Fields};
use datafusion::arrow::row::{RowConverter, SortField};
use datafusion_common::{Result, ScalarValue, exec_err, plan_err};
use datafusion_expr::type_coercion::binary::comparison_coercion;
use datafusion_expr::{
    ColumnarValue, Expr, HigherOrderFunctionArgs, HigherOrderReturnFieldArgs, HigherOrderSignature,
    HigherOrderUDFImpl, LambdaParametersProgress, ValueOrLambda, Volatility,
};

use crate::scalar::array::lambda_utils::values_lambda_triple;

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkMapZipWith {
    signature: HigherOrderSignature,
}

impl Default for SparkMapZipWith {
    fn default() -> Self {
        Self::new()
    }
}

impl SparkMapZipWith {
    pub fn new() -> Self {
        Self {
            signature: HigherOrderSignature::exact(
                vec![
                    ValueOrLambda::Value(()),
                    ValueOrLambda::Value(()),
                    ValueOrLambda::Lambda(()),
                ],
                Volatility::Immutable,
            ),
        }
    }
}

/// The key and value fields of a map type.
fn map_fields(name: &str, map: &DataType) -> Result<(FieldRef, FieldRef)> {
    let DataType::Map(entries, _) = map else {
        return plan_err!("{name} expected a map, got {map}");
    };
    let DataType::Struct(fields) = entries.data_type() else {
        return plan_err!("{name} expected key and value fields");
    };
    match fields.iter().collect::<Vec<_>>().as_slice() {
        [key, value] => Ok((Arc::clone(key), Arc::clone(value))),
        _ => plan_err!("{name} expected key and value fields"),
    }
}

impl HigherOrderUDFImpl for SparkMapZipWith {
    fn name(&self) -> &str {
        "map_zip_with"
    }

    fn signature(&self) -> &HigherOrderSignature {
        &self.signature
    }

    fn short_circuits(&self) -> bool {
        // The lambda is never evaluated for null maps.
        true
    }

    fn conditional_arguments<'a>(
        &self,
        args: &'a [Expr],
    ) -> Option<(Vec<&'a Expr>, Vec<&'a Expr>)> {
        let (lambda, maps) = args.split_last()?;
        Some((maps.iter().collect(), vec![lambda]))
    }

    fn lambda_parameters(
        &self,
        _step: usize,
        fields: &[ValueOrLambda<FieldRef, Option<FieldRef>>],
    ) -> Result<LambdaParametersProgress> {
        let (left, right, _) = values_lambda_triple(self.name(), fields)?;
        let (key, left_value) = map_fields(self.name(), left.data_type())?;
        let (_, right_value) = map_fields(self.name(), right.data_type())?;
        // A key may be missing from either map, so both values may be NULL.
        let nullable = |f: FieldRef| Arc::new(f.as_ref().clone().with_nullable(true));
        Ok(LambdaParametersProgress::Complete(vec![vec![
            key,
            nullable(left_value),
            nullable(right_value),
        ]]))
    }

    fn return_field_from_args(&self, args: HigherOrderReturnFieldArgs) -> Result<FieldRef> {
        let (left, right, lambda) = values_lambda_triple(self.name(), args.arg_fields)?;
        let (key, _) = map_fields(self.name(), left.data_type())?;
        let value = Arc::new(Field::new(
            "value",
            lambda.data_type().clone(),
            lambda.is_nullable(),
        ));
        let entries = Arc::new(Field::new(
            "entries",
            DataType::Struct(Fields::from(vec![key, value])),
            false,
        ));
        Ok(Arc::new(Field::new(
            "",
            DataType::Map(entries, false),
            left.is_nullable() || right.is_nullable(),
        )))
    }

    fn invoke_with_args(&self, args: HigherOrderFunctionArgs) -> Result<ColumnarValue> {
        let rows = args.number_rows;
        let (left, right, lambda) = values_lambda_triple(self.name(), &args.args)?;
        let (left, right) = (left.to_array(rows)?, right.to_array(rows)?);
        if left.null_count() == rows || right.null_count() == rows {
            return Ok(ColumnarValue::Scalar(ScalarValue::try_new_null(
                args.return_type(),
            )?));
        }
        let (left, right) = (left.as_map(), right.as_map());
        let DataType::Map(entries, _) = args.return_field.data_type() else {
            return exec_err!(
                "map_zip_with expected to return a map, got {}",
                args.return_field
            );
        };
        let DataType::Struct(entry_fields) = entries.data_type() else {
            return exec_err!("map_zip_with expected map entries, got {entries}");
        };

        let converter = RowConverter::new(vec![SortField::new(left.keys().data_type().clone())])?;
        let left_keys = converter.convert_columns(&[Arc::clone(left.keys())])?;
        let right_keys = converter.convert_columns(&[Arc::clone(right.keys())])?;

        let mut offsets = Vec::with_capacity(rows + 1);
        offsets.push(0_i32);
        // Per entry: where its key comes from, and the index of its value in either map.
        let mut key_sources: Vec<(usize, usize)> = vec![];
        let mut left_indices = UInt32Builder::new();
        let mut right_indices = UInt32Builder::new();
        let mut row_numbers = UInt32Builder::new();
        let mut valid = Vec::with_capacity(rows);
        for row in 0..rows {
            let is_valid = left.is_valid(row) && right.is_valid(row);
            let mut entries: Vec<(Option<usize>, Option<usize>)> = vec![];
            if is_valid {
                let mut positions = HashMap::new();
                let left_range =
                    left.value_offsets()[row] as usize..left.value_offsets()[row + 1] as usize;
                let right_range =
                    right.value_offsets()[row] as usize..right.value_offsets()[row + 1] as usize;
                for i in left_range {
                    if let Entry::Vacant(e) = positions.entry(left_keys.row(i)) {
                        e.insert(entries.len());
                        entries.push((Some(i), None));
                    }
                }
                for j in right_range {
                    match positions.entry(right_keys.row(j)) {
                        Entry::Vacant(e) => {
                            e.insert(entries.len());
                            entries.push((None, Some(j)));
                        }
                        Entry::Occupied(e) => {
                            let entry = &mut entries[*e.get()];
                            if entry.1.is_none() {
                                entry.1 = Some(j);
                            }
                        }
                    }
                }
            }
            for (l, r) in &entries {
                key_sources.push(match (l, r) {
                    (Some(i), _) => (0, *i),
                    (None, Some(j)) => (1, *j),
                    (None, None) => return exec_err!("map_zip_with: an entry with no key"),
                });
                left_indices.append_option(l.map(|i| i as u32));
                right_indices.append_option(r.map(|j| j as u32));
                row_numbers.append_value(row as u32);
            }
            valid.push(is_valid);
            let end = offsets[offsets.len() - 1] + i32::try_from(entries.len()).unwrap_or(i32::MAX);
            offsets.push(end);
        }

        let (left_indices, right_indices, row_numbers) = (
            left_indices.finish(),
            right_indices.finish(),
            row_numbers.finish(),
        );
        let (keys, values): (ArrayRef, ArrayRef) = if key_sources.is_empty() {
            (
                new_empty_array(entry_fields[0].data_type()),
                new_empty_array(entry_fields[1].data_type()),
            )
        } else {
            let keys = interleave(&[left.keys().as_ref(), right.keys().as_ref()], &key_sources)?;
            let left_values = take(left.values(), &left_indices, None)?;
            let right_values = take(right.values(), &right_indices, None)?;
            let (key_param, left_param, right_param) = (
                || Ok(Arc::clone(&keys)),
                || Ok(Arc::clone(&left_values)),
                || Ok(Arc::clone(&right_values)),
            );
            let values = lambda
                .evaluate(&[&key_param, &left_param, &right_param], |arrays| {
                    Ok(take_arrays(arrays, &row_numbers, None)?)
                })?
                .into_array(row_numbers.len())?;
            (keys, values)
        };
        let entries_array = StructArray::try_new(entry_fields.clone(), vec![keys, values], None)?;
        Ok(ColumnarValue::Array(Arc::new(MapArray::try_new(
            Arc::clone(entries),
            OffsetBuffer::new(offsets.into()),
            entries_array,
            Some(NullBuffer::from(valid)),
            false,
        )?) as ArrayRef))
    }

    fn coerce_value_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let [left, right] = arg_types else {
            return plan_err!("map_zip_with expects two maps, got {arg_types:?}");
        };
        let (left_key, left_value) = map_fields(self.name(), left)?;
        let (right_key, right_value) = map_fields(self.name(), right)?;
        // Spark casts both maps' keys to their common type.
        let Some(key_type) = comparison_coercion(left_key.data_type(), right_key.data_type())
        else {
            return plan_err!(
                "The input to function map_zip_with should have been two maps with compatible key types, but the key types are [{}, {}]",
                left_key.data_type(),
                right_key.data_type()
            );
        };
        let with_key = |key: &FieldRef, value: FieldRef, map: &DataType| -> DataType {
            let DataType::Map(entries, sorted) = map else {
                return map.clone();
            };
            let key = Arc::new(key.as_ref().clone().with_data_type(key_type.clone()));
            DataType::Map(
                Arc::new(
                    entries
                        .as_ref()
                        .clone()
                        .with_data_type(DataType::Struct(Fields::from(vec![key, value]))),
                ),
                *sorted,
            )
        };
        Ok(vec![
            with_key(&left_key, left_value, left),
            with_key(&right_key, right_value, right),
        ])
    }
}
