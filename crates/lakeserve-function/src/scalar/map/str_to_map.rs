use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayBuilder, ArrayRef, AsArray, ListArray, StringArray, StringBuilder,
};
use datafusion::arrow::buffer::NullBuffer;
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion_common::utils::take_function_args;
use datafusion_common::{Result, internal_err};
use datafusion_expr::function::Hint;
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use datafusion_functions::utils::make_scalar_function;
use lakeserve_common::spec::{ARROW_MAP_KEY_FIELD_NAME, ARROW_MAP_VALUE_FIELD_NAME};

use crate::functions_utils::StrMemo;
use crate::scalar::map::utils::{
    map_from_keys_values_offsets_nulls, map_type_from_key_value_types,
};
use crate::scalar::string::spark_split::{SparkSplit, for_each_part, parse_regex};

/// Spark-compatible `str_to_map` expression
/// <https://spark.apache.org/docs/latest/api/sql/index.html#str_to_map>
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct StrToMap {
    signature: Signature,
    last_value_wins: bool,
}

impl StrToMap {
    pub fn new(last_value_wins: bool) -> Self {
        Self {
            signature: Signature::exact(vec![DataType::Utf8; 3], Volatility::Immutable),
            last_value_wins,
        }
    }

    pub fn last_value_wins(&self) -> bool {
        self.last_value_wins
    }
}

impl ScalarUDFImpl for StrToMap {
    fn name(&self) -> &str {
        "str_to_map"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(map_type_from_key_value_types(
            &DataType::Utf8,
            &DataType::Utf8,
        ))
    }

    fn invoke_with_args(&self, args: datafusion_expr::ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [strs, pair_delims, key_value_delims] = take_function_args("str_to_map", args.args)?;
        let split_func = SparkSplit::new();

        let args_for_split = vec![strs, pair_delims];
        let fields_for_split = vec![args.arg_fields[0].clone(), args.arg_fields[1].clone()];
        let scalars_for_split = args_for_split
            .iter()
            .map(|arg| match arg {
                ColumnarValue::Scalar(scalar) => Some(scalar),
                _ => None,
            })
            .collect::<Vec<_>>();
        let split_return_field = split_func.return_field_from_args(ReturnFieldArgs {
            arg_fields: fields_for_split.as_slice(),
            scalar_arguments: scalars_for_split.as_slice(),
        })?;

        let split_result = split_func.invoke_with_args(ScalarFunctionArgs {
            args: args_for_split,
            arg_fields: fields_for_split,
            number_rows: args.number_rows,
            return_field: split_return_field,
            config_options: args.config_options,
        })?;

        let last_value_wins = self.last_value_wins;
        make_scalar_function(
            move |args| str_to_map_inner(args, last_value_wins),
            vec![Hint::Pad, Hint::AcceptsSingular],
        )(&[split_result, key_value_delims])
    }
}

fn str_to_map_inner(args: &[ArrayRef], last_value_wins: bool) -> Result<ArrayRef> {
    let [pair_strs, key_value_delims] = take_function_args("str_to_map", args)?;
    let pair_lists = pair_strs.as_list::<i32>();
    match (
        pair_lists.values().as_any().downcast_ref::<StringArray>(),
        key_value_delims.as_any().downcast_ref::<StringArray>(),
    ) {
        (Some(pair_strs), Some(key_value_delim_strs)) => {
            let pair_offsets = pair_lists.offsets().as_ref();
            let result_row_cnt = pair_offsets.last().cloned().unwrap_or(0) as usize;
            let text = pair_strs.value_data().len();
            let mut keys = StringBuilder::with_capacity(result_row_cnt, text);
            let mut values = StringBuilder::with_capacity(result_row_cnt, text);

            // A constant delimiter arrives once, a column with one value for each row.
            let constant = key_value_delim_strs.len() == 1;
            // A row without a delimiter has no map. Its pairs are read for their offsets only.
            let nulls = if !constant {
                NullBuffer::union(pair_lists.nulls(), key_value_delim_strs.nulls())
            } else if key_value_delim_strs.is_null(0) {
                Some(NullBuffer::new_null(pair_lists.len()))
            } else {
                pair_lists.nulls().cloned()
            };
            let mut delims = StrMemo::new();

            for rn in 0..pair_offsets.len() - 1 {
                if pair_lists.is_null(rn) {
                    continue;
                }
                let key_value_delim = delims.get_or_try_insert_ref(
                    key_value_delim_strs.value(if constant { 0 } else { rn }),
                    parse_regex,
                )?;

                for pair_rn in pair_offsets[rn]..pair_offsets[rn + 1] {
                    let pair = pair_strs.value(pair_rn as usize);
                    let mut is_key = true;
                    for_each_part(pair, key_value_delim, 2, |part| {
                        let texts = if is_key { &mut keys } else { &mut values };
                        texts.append_value(part);
                        is_key = false;
                    })?;
                    if values.len() < keys.len() {
                        values.append_null();
                    }
                }
            }

            let create_list_array = |values: StringArray, name: &str, nullable: bool| {
                Arc::new(ListArray::new(
                    Arc::new(Field::new(name, DataType::Utf8, nullable)),
                    pair_lists.offsets().clone(),
                    Arc::new(values),
                    nulls.clone(),
                ))
            };

            let keys = create_list_array(keys.finish(), ARROW_MAP_KEY_FIELD_NAME, false);
            let values = create_list_array(values.finish(), ARROW_MAP_VALUE_FIELD_NAME, true);

            map_from_keys_values_offsets_nulls(
                keys.values(),
                values.values(),
                keys.offsets(),
                values.offsets(),
                keys.nulls(),
                values.nulls(),
                last_value_wins,
            )
        }
        _ => internal_err!("str_to_map: failed to downcast arguments to StringArrays"),
    }
}
