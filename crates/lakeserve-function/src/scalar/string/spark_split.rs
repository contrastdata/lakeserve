use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, GenericStringArray, Int32Array, ListArray, ListBuilder, OffsetSizeTrait,
    StringBuilder,
};
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion_common::utils::take_function_args;
use datafusion_common::{Result, ScalarValue};
use datafusion_expr::function::Hint;
use datafusion_expr::{ScalarFunctionArgs, ScalarUDFImpl};
use datafusion_expr_common::columnar_value::ColumnarValue;
use datafusion_expr_common::signature::{Signature, Volatility};
use fancy_regex::Regex;

use crate::error::{generic_exec_err, generic_internal_err, unsupported_data_types_exec_err};
use crate::functions_nested_utils::opt_downcast_arg;
use crate::functions_utils::{StrMemo, make_scalar_function};
use crate::scalar::string::java_regex;

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkSplit {
    signature: Signature,
}

impl Default for SparkSplit {
    fn default() -> Self {
        Self::new()
    }
}
impl SparkSplit {
    pub const NAME: &'static str = "split";
    pub fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for SparkSplit {
    fn name(&self) -> &str {
        Self::NAME
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::List(Arc::new(Field::new_list_field(
            DataType::Utf8,
            true,
        ))))
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let err = || {
            Err(unsupported_data_types_exec_err(
                Self::NAME,
                "Expected (STRING, STRING) or (STRING, STRING, INT). Adjust the value to match the syntax, or change its target type. Use try_cast to handle malformed input and return NULL instead",
                arg_types,
            ))
        };

        let mut res_types = vec![];
        for i in 0..=1 {
            res_types.push(match arg_types.get(i) {
                Some(DataType::Utf8 | DataType::LargeUtf8) => Ok(arg_types[i].clone()),
                Some(DataType::Null | DataType::Utf8View) => Ok(DataType::Utf8),
                _ => err(),
            });
        }
        if arg_types.len() == 3 {
            res_types.push(if arg_types[2].is_null() || arg_types[2].is_integer() {
                Ok(DataType::Int32)
            } else {
                err()
            });
        }
        res_types.into_iter().collect::<Result<Vec<_>>>()
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs { mut args, .. } = args;
        if args.len() == 2 {
            args.push(ColumnarValue::Scalar(ScalarValue::Int32(Some(-1))));
        }
        make_scalar_function(
            spark_split_inner,
            vec![Hint::Pad, Hint::AcceptsSingular, Hint::AcceptsSingular],
        )(&args)
    }
}

fn spark_split_inner(args: &[ArrayRef]) -> Result<ArrayRef> {
    match (args[0].data_type(), args[1].data_type()) {
        (DataType::LargeUtf8, DataType::LargeUtf8) => spark_split_inner_downcast::<i64, i64>(args),
        (_, DataType::LargeUtf8) => spark_split_inner_downcast::<i32, i64>(args),
        (DataType::LargeUtf8, _) => spark_split_inner_downcast::<i64, i32>(args),
        _ => spark_split_inner_downcast::<i32, i32>(args),
    }
}

fn spark_split_inner_downcast<FirstOffset, SecondOffset>(args: &[ArrayRef]) -> Result<ArrayRef>
where
    FirstOffset: OffsetSizeTrait,
    SecondOffset: OffsetSizeTrait,
{
    let [values_arr, format_arr, limit_arr] = take_function_args(SparkSplit::NAME, args)?;
    let values: Arc<Option<&GenericStringArray<FirstOffset>>> = Arc::new(
        values_arr
            .as_any()
            .downcast_ref::<GenericStringArray<FirstOffset>>(),
    );
    let format: Arc<Option<&GenericStringArray<SecondOffset>>> = Arc::new(
        format_arr
            .as_any()
            .downcast_ref::<GenericStringArray<SecondOffset>>(),
    );
    let limit = opt_downcast_arg!(limit_arr, Int32Array);

    match (values.as_ref(), format.as_ref(), limit.as_ref()) {
        (Some(values), Some(format), Some(limit)) => {
            let format_scalar_opt = (format.len() == 1 && format.is_valid(0))
                .then(|| parse_regex(format.value(0)))
                .transpose()?;
            let limit_scalar_opt = (limit.len() == 1 && limit.is_valid(0)).then(|| limit.value(0));
            let is_format_null = format.len() == 1 && format.is_null(0);
            let is_limit_null = limit.len() == 1 && limit.is_null(0);

            let mut builder = ListBuilder::new(StringBuilder::new());
            // Compile each distinct column pattern once per batch, not per row.
            let mut regex_memo = StrMemo::new();
            for i in 0..args[0].len() {
                let format_is_null = if format.len() == 1 {
                    is_format_null
                } else {
                    format.is_null(i)
                };
                let limit_is_null = if limit.len() == 1 {
                    is_limit_null
                } else {
                    limit.is_null(i)
                };
                if format_is_null || limit_is_null || values.is_null(i) {
                    builder.append_null();
                } else {
                    let format_regex = regex_memo.resolve(
                        format_scalar_opt.as_ref(),
                        || format.value(i),
                        parse_regex,
                    )?;
                    let limit = limit_scalar_opt.unwrap_or_else(|| limit.value(i));

                    let values_format: Vec<Option<String>> =
                        split_to_array(values.value(i), format_regex, limit)?;
                    builder.append_value(values_format);
                }
            }
            let array: ListArray = builder.finish();
            Ok(Arc::new(array))
        }
        _ => Err(generic_internal_err(
            SparkSplit::NAME,
            "Could not downcast arguments to arrow arrays",
        )),
    }
}

pub fn parse_regex(format: &str) -> Result<Regex> {
    java_regex::compile(format)
        .map_err(|error| generic_exec_err(SparkSplit::NAME, &error.to_string()))
}

pub fn split_to_array(value: &str, format: &Regex, limit: i32) -> Result<Vec<Option<String>>> {
    if format.as_str().is_empty() && !value.is_empty() {
        return Ok(value
            .chars()
            .take(if limit > 0 {
                limit as usize
            } else {
                usize::MAX
            })
            .map(|ch| Some(ch.to_string()))
            .collect());
    }
    let mut values = Vec::new();
    let mut start = 0;
    if limit != 1 {
        for captures in java_regex::captures_iter(format, value) {
            let captures = captures?;
            let matched = captures.get(0).ok_or_else(|| {
                generic_internal_err(SparkSplit::NAME, "Missing regular expression match")
            })?;
            if matched.start() == 0 && matched.end() == 0 {
                continue;
            }
            values.push(Some(value[start..matched.start()].to_string()));
            start = matched.end();
            if limit > 0 && values.len() == limit as usize - 1 {
                break;
            }
        }
    }
    values.push(Some(value[start..].to_string()));
    Ok(values)
}

#[cfg(test)]
#[expect(clippy::expect_used)]
mod tests {
    use datafusion::arrow::array::{Int32Array, ListArray, StringArray};

    use super::*;

    /// A delimiter supplied as a column selects the split pattern per row;
    /// null inputs yield null outputs.
    #[test]
    fn split_with_column_pattern() -> Result<()> {
        let values: ArrayRef = Arc::new(StringArray::from(vec![
            Some("a-b-c"),
            Some("a:b"),
            None,
            Some("x-y"),
        ]));
        let formats: ArrayRef = Arc::new(StringArray::from(vec![
            Some("-"),
            Some(":"),
            Some("-"),
            Some("-"),
        ]));
        let limits: ArrayRef = Arc::new(Int32Array::from(vec![-1, -1, -1, -1]));
        let output = spark_split_inner(&[values, formats, limits])?;
        let output = output
            .as_any()
            .downcast_ref::<ListArray>()
            .expect("list output");
        assert_eq!(output.len(), 4);
        let first = output.value(0);
        let first = first
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("string parts");
        assert_eq!(
            (first.len(), first.value(0), first.value(1), first.value(2)),
            (3, "a", "b", "c")
        );
        let second = output.value(1);
        let second = second
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("string parts");
        assert_eq!(
            (second.len(), second.value(0), second.value(1)),
            (2, "a", "b")
        );
        assert!(output.is_null(2));
        // Row 3 reuses "-" after row 0 compiled it: the memoized regex must
        // split exactly as a fresh compile would.
        let fourth = output.value(3);
        let fourth = fourth
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("string parts");
        assert_eq!(
            (fourth.len(), fourth.value(0), fourth.value(1)),
            (2, "x", "y")
        );
        Ok(())
    }

    #[test]
    fn split_java_line_terminators() -> Result<()> {
        for terminator in ["\n", "\r", "\r\n", "\u{85}", "\u{2028}", "\u{2029}"] {
            let value = format!("a{terminator}b");
            assert_eq!(
                split_to_array(&value, &parse_regex(".")?, -1)?,
                vec![
                    Some(String::new()),
                    Some(terminator.to_string()),
                    Some(String::new())
                ]
            );
            assert_eq!(
                split_to_array(&value, &parse_regex("(?m)^")?, -1)?,
                vec![Some(format!("a{terminator}")), Some("b".to_string())]
            );
            assert_eq!(
                split_to_array(&value, &parse_regex("(?s).")?, -1)?.len(),
                value.chars().count() + 1
            );
        }
        Ok(())
    }

    #[test]
    fn split_empty_matches_and_limits() -> Result<()> {
        for (value, pattern, limit, expected) in [
            ("abc", "", -1, vec!["a", "b", "c"]),
            ("abc", "", 1, vec!["a"]),
            ("abc", "", 2, vec!["a", "b"]),
            ("é中😀", "", 0, vec!["é", "中", "😀"]),
            ("", "", -1, vec![""]),
            ("abc", "^", -1, vec!["abc"]),
            ("abc", r"\Q\E", -1, vec!["a", "b", "c", ""]),
            ("abc", "(?=b)", -1, vec!["a", "bc"]),
            ("a", "a*", -1, vec!["", "", ""]),
            ("a,b,", ",", 0, vec!["a", "b", ""]),
            ("a,b,", ",", 1, vec!["a,b,"]),
            ("a,b,", ",", 2, vec!["a", "b,"]),
            ("a\r\n", "$", -1, vec!["a", "\r\n", ""]),
            ("a\r\n", "(?d)$", -1, vec!["a\r", "\n", ""]),
        ] {
            assert_eq!(
                split_to_array(value, &parse_regex(pattern)?, limit)?,
                expected
                    .into_iter()
                    .map(|part| Some(part.to_string()))
                    .collect::<Vec<_>>()
            );
        }
        assert_eq!(
            SparkSplit::new().coerce_types(&[DataType::Utf8View, DataType::Utf8View])?,
            vec![DataType::Utf8, DataType::Utf8]
        );
        Ok(())
    }
}
