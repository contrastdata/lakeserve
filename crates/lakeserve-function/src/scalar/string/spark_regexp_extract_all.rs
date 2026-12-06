use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, GenericStringArray, Int64Array, ListArray, ListBuilder, OffsetSizeTrait,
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
pub struct SparkRegexpExtract {
    signature: Signature,
}

impl Default for SparkRegexpExtract {
    fn default() -> Self {
        Self::new()
    }
}

impl SparkRegexpExtract {
    pub const NAME: &'static str = "regexp_extract";

    pub fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for SparkRegexpExtract {
    fn name(&self) -> &str {
        Self::NAME
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        coerce_regexp_extract_types(Self::NAME, arg_types)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs { mut args, .. } = args;
        if args.len() == 2 {
            args.push(ColumnarValue::Scalar(ScalarValue::Int64(Some(1))));
        }
        make_scalar_function(
            regexp_extract_inner,
            vec![Hint::Pad, Hint::AcceptsSingular, Hint::AcceptsSingular],
        )(&args)
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkRegexpExtractAll {
    signature: Signature,
}

impl Default for SparkRegexpExtractAll {
    fn default() -> Self {
        Self::new()
    }
}

impl SparkRegexpExtractAll {
    pub const NAME: &'static str = "regexp_extract_all";

    pub fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for SparkRegexpExtractAll {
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
        coerce_regexp_extract_types(Self::NAME, arg_types)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs { mut args, .. } = args;
        if args.len() == 2 {
            args.push(ColumnarValue::Scalar(ScalarValue::Int64(Some(1))));
        }
        make_scalar_function(
            regexp_extract_all_inner,
            vec![Hint::Pad, Hint::AcceptsSingular, Hint::AcceptsSingular],
        )(&args)
    }
}

fn regexp_extract_inner(args: &[ArrayRef]) -> Result<ArrayRef> {
    match args[0].data_type() {
        DataType::LargeUtf8 => regexp_extract_downcast::<i64>(args),
        _ => regexp_extract_downcast::<i32>(args),
    }
}

fn regexp_extract_downcast<O: OffsetSizeTrait>(args: &[ArrayRef]) -> Result<ArrayRef> {
    let [values_arr, pattern_arr, idx_arr] = take_function_args(SparkRegexpExtract::NAME, args)?;
    let values = values_arr.as_any().downcast_ref::<GenericStringArray<O>>();
    let pattern = string_array_like(pattern_arr);
    let idx = opt_downcast_arg!(idx_arr, Int64Array);

    match (values, pattern.as_deref(), idx.as_ref()) {
        (Some(values), Some(pattern), Some(idx)) => {
            let pattern_len = pattern.len_();
            let idx_len = idx.len();

            let pattern_scalar_opt = (pattern_len == 1 && pattern.is_valid_(0))
                .then(|| parse_regex(SparkRegexpExtract::NAME, pattern.value_(0)))
                .transpose()?;
            let idx_scalar_opt = (idx_len == 1 && idx.is_valid(0)).then(|| idx.value(0));
            let is_pattern_null = pattern_len == 1 && pattern.is_null_(0);
            let is_idx_null = idx_len == 1 && idx.is_null(0);

            let mut builder = StringBuilder::new();
            // Compile each distinct column pattern once per batch, not per row.
            let mut regex_memo = StrMemo::new();
            for i in 0..args[0].len() {
                let pattern_is_null = if pattern_len == 1 {
                    is_pattern_null
                } else {
                    pattern.is_null_(i)
                };
                let idx_is_null = if idx_len == 1 {
                    is_idx_null
                } else {
                    idx.is_null(i)
                };

                if pattern_is_null || idx_is_null || values.is_null(i) {
                    builder.append_null();
                } else {
                    let re = regex_memo.resolve(
                        pattern_scalar_opt.as_ref(),
                        || pattern.value_(i),
                        |p| parse_regex(SparkRegexpExtract::NAME, p),
                    )?;
                    let group_idx = idx_scalar_opt.unwrap_or_else(|| idx.value(i));
                    builder.append_value(extract_first_match(
                        SparkRegexpExtract::NAME,
                        values.value(i),
                        re,
                        group_idx,
                    )?);
                }
            }
            Ok(Arc::new(builder.finish()))
        }
        _ => Err(generic_internal_err(
            SparkRegexpExtract::NAME,
            "Could not downcast arguments to arrow arrays",
        )),
    }
}

fn regexp_extract_all_inner(args: &[ArrayRef]) -> Result<ArrayRef> {
    match args[0].data_type() {
        DataType::LargeUtf8 => regexp_extract_all_downcast::<i64>(args),
        _ => regexp_extract_all_downcast::<i32>(args),
    }
}

fn regexp_extract_all_downcast<O: OffsetSizeTrait>(args: &[ArrayRef]) -> Result<ArrayRef> {
    let [values_arr, pattern_arr, idx_arr] = take_function_args(SparkRegexpExtractAll::NAME, args)?;
    let values = values_arr.as_any().downcast_ref::<GenericStringArray<O>>();
    let pattern = string_array_like(pattern_arr);
    let idx = opt_downcast_arg!(idx_arr, Int64Array);

    match (values, pattern.as_deref(), idx.as_ref()) {
        (Some(values), Some(pattern), Some(idx)) => {
            let pattern_len = pattern.len_();
            let idx_len = idx.len();

            let pattern_scalar_opt = (pattern_len == 1 && pattern.is_valid_(0))
                .then(|| parse_regex(SparkRegexpExtractAll::NAME, pattern.value_(0)))
                .transpose()?;
            let idx_scalar_opt = (idx_len == 1 && idx.is_valid(0)).then(|| idx.value(0));
            let is_pattern_null = pattern_len == 1 && pattern.is_null_(0);
            let is_idx_null = idx_len == 1 && idx.is_null(0);

            let mut builder = ListBuilder::new(StringBuilder::new());
            // Fast path: a scalar pattern that needs none of fancy-regex's features and cannot
            // match the empty string, extracting group 0, runs on the plain `regex` engine and
            // appends each match straight into the builder (no per-match `String`). The plain
            // regex is compiled once per batch, as the scalar fancy-regex pattern above is.
            if let (Some(_), Some(0), false) = (
                pattern_scalar_opt.as_ref(),
                idx_scalar_opt,
                is_pattern_null || is_idx_null,
            ) && let Some(re) = plain_regex(pattern.value_(0))
            {
                for i in 0..values.len() {
                    if values.is_null(i) {
                        builder.append_null();
                    } else {
                        for m in re.find_iter(values.value(i)) {
                            builder.values().append_value(m.as_str());
                        }
                        builder.append(true);
                    }
                }
                let array: ListArray = builder.finish();
                return Ok(Arc::new(array));
            }
            // Compile each distinct column pattern once per batch, not per row.
            let mut regex_memo = StrMemo::new();
            for i in 0..args[0].len() {
                let pattern_is_null = if pattern_len == 1 {
                    is_pattern_null
                } else {
                    pattern.is_null_(i)
                };
                let idx_is_null = if idx_len == 1 {
                    is_idx_null
                } else {
                    idx.is_null(i)
                };

                if pattern_is_null || idx_is_null || values.is_null(i) {
                    builder.append_null();
                } else {
                    let re = regex_memo.resolve(
                        pattern_scalar_opt.as_ref(),
                        || pattern.value_(i),
                        |p| parse_regex(SparkRegexpExtractAll::NAME, p),
                    )?;
                    let group_idx = idx_scalar_opt.unwrap_or_else(|| idx.value(i));
                    let matches = extract_all_matches(
                        SparkRegexpExtractAll::NAME,
                        values.value(i),
                        re,
                        group_idx,
                    )?;
                    builder.append_value(matches);
                }
            }
            let array: ListArray = builder.finish();
            Ok(Arc::new(array))
        }
        _ => Err(generic_internal_err(
            SparkRegexpExtractAll::NAME,
            "Could not downcast arguments to arrow arrays",
        )),
    }
}

fn coerce_regexp_extract_types(
    function_name: &str,
    arg_types: &[DataType],
) -> Result<Vec<DataType>> {
    if !(2..=3).contains(&arg_types.len()) {
        return Err(unsupported_data_types_exec_err(
            function_name,
            "Expected (STRING, STRING) or (STRING, STRING, INT)",
            arg_types,
        ));
    }

    let mut res_types = vec![];
    for i in 0..=1 {
        res_types.push(match arg_types.get(i) {
            Some(DataType::Utf8 | DataType::LargeUtf8) => Ok(arg_types[i].clone()),
            Some(DataType::Null | DataType::Utf8View) => Ok(DataType::Utf8),
            _ => Err(unsupported_data_types_exec_err(
                function_name,
                "Expected (STRING, STRING) or (STRING, STRING, INT)",
                arg_types,
            )),
        });
    }
    if arg_types.len() == 3 {
        res_types.push(if arg_types[2].is_null() || arg_types[2].is_integer() {
            Ok(DataType::Int64)
        } else {
            Err(unsupported_data_types_exec_err(
                function_name,
                "Expected (STRING, STRING) or (STRING, STRING, INT)",
                arg_types,
            ))
        });
    }
    res_types.into_iter().collect::<Result<Vec<_>>>()
}

trait StringArrayLike {
    fn len_(&self) -> usize;
    fn is_valid_(&self, i: usize) -> bool;
    fn is_null_(&self, i: usize) -> bool;
    fn value_(&self, i: usize) -> &str;
}

impl<O: OffsetSizeTrait> StringArrayLike for GenericStringArray<O> {
    fn len_(&self) -> usize {
        self.len()
    }
    fn is_valid_(&self, i: usize) -> bool {
        self.is_valid(i)
    }
    fn is_null_(&self, i: usize) -> bool {
        self.is_null(i)
    }
    fn value_(&self, i: usize) -> &str {
        self.value(i)
    }
}

fn string_array_like(array: &ArrayRef) -> Option<Box<dyn StringArrayLike + '_>> {
    if let Some(array) = array.as_any().downcast_ref::<GenericStringArray<i32>>() {
        Some(Box::new(array))
    } else {
        array
            .as_any()
            .downcast_ref::<GenericStringArray<i64>>()
            .map(|array| Box::new(array) as Box<dyn StringArrayLike>)
    }
}

impl<T: StringArrayLike + ?Sized> StringArrayLike for &T {
    fn len_(&self) -> usize {
        (**self).len_()
    }
    fn is_valid_(&self, i: usize) -> bool {
        (**self).is_valid_(i)
    }
    fn is_null_(&self, i: usize) -> bool {
        (**self).is_null_(i)
    }
    fn value_(&self, i: usize) -> &str {
        (**self).value_(i)
    }
}

/// The plain `regex` twin of a Java pattern, when its translation compiles without fancy-regex
/// (no lookaround, backreferences, possessives or `\G`) and cannot match the empty string, so
/// `find_iter` steps exactly as `java_regex::captures_iter` does. fancy-regex delegates such
/// patterns to the same engine, so the matches are the same.
fn plain_regex(pattern: &str) -> Option<regex::Regex> {
    let translated = java_regex::translate(pattern).ok()?;
    // `\G` and Java possessive quantifiers (`x++`, `x*+`, `x?+`, `x{n}+`) need fancy-regex;
    // plain `regex` would read the latter as nested greedy repetition. Over-rejecting is safe.
    if translated.contains(r"\G")
        || ["++", "*+", "?+", "}+"]
            .iter()
            .any(|p| translated.contains(p))
    {
        return None;
    }
    let hir = regex_syntax::parse(&translated).ok()?;
    if hir.properties().minimum_len().is_none_or(|len| len == 0) {
        return None;
    }
    regex::Regex::new(&translated).ok()
}

fn parse_regex(function_name: &str, pattern: &str) -> Result<Regex> {
    java_regex::compile(pattern)
        .map_err(|error| generic_exec_err(function_name, &error.to_string()))
}

fn validate_group_idx(function_name: &str, group_idx: i64) -> Result<usize> {
    if group_idx < 0 {
        return Err(generic_exec_err(
            function_name,
            &format!("The group index must be non-negative, but got {group_idx}"),
        ));
    }
    Ok(group_idx as usize)
}

fn extract_capture(
    function_name: &str,
    caps: &fancy_regex::Captures<'_, str>,
    group_idx: i64,
) -> Result<String> {
    let group_idx = validate_group_idx(function_name, group_idx)?;
    let max_group_idx = caps.len().saturating_sub(1);
    if group_idx > max_group_idx {
        return Err(generic_exec_err(
            function_name,
            &format!("Expects group index between 0 and {max_group_idx}, but got {group_idx}"),
        ));
    }
    Ok(caps
        .get(group_idx)
        .map(|m| m.as_str())
        .unwrap_or("")
        .to_string())
}

fn extract_first_match(
    function_name: &str,
    value: &str,
    re: &Regex,
    group_idx: i64,
) -> Result<String> {
    validate_group_idx(function_name, group_idx)?;
    match re
        .captures(value)
        .map_err(|error| generic_exec_err(function_name, &error.to_string()))?
    {
        Some(caps) => extract_capture(function_name, &caps, group_idx),
        None => Ok(String::new()),
    }
}

fn extract_all_matches(
    function_name: &str,
    value: &str,
    re: &Regex,
    group_idx: i64,
) -> Result<Vec<Option<String>>> {
    validate_group_idx(function_name, group_idx)?;
    let mut results = Vec::new();
    for caps in java_regex::captures_iter(re, value) {
        results.push(Some(extract_capture(function_name, &caps?, group_idx)?));
    }
    Ok(results)
}

#[cfg(test)]
#[expect(clippy::expect_used)]
mod tests {
    use datafusion::arrow::array::{Int64Array, ListArray, StringArray};

    use super::*;

    fn strings(values: Vec<Option<&str>>) -> ArrayRef {
        Arc::new(StringArray::from(values))
    }

    /// A pattern supplied as a column selects the regex per row; null patterns
    /// yield null outputs and an invalid pattern in the column errors.
    #[test]
    fn extract_with_column_pattern() -> Result<()> {
        let values = strings(vec![Some("a11b"), Some("a22b"), Some("xyz"), Some("a33b")]);
        let patterns = strings(vec![
            Some("([0-9]+)"),
            Some("([0-9]+)"),
            None,
            Some("([a-z]+)"),
        ]);
        let idx: ArrayRef = Arc::new(Int64Array::from(vec![1i64, 1, 1, 1]));
        let output = regexp_extract_inner(&[values.clone(), patterns, idx.clone()])?;
        let output = output
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("string output");
        assert_eq!(output.value(0), "11");
        assert_eq!(output.value(1), "22");
        assert!(output.is_null(2));
        assert_eq!(output.value(3), "a");

        let invalid = strings(vec![Some("("), Some("("), Some("("), Some("(")]);
        assert!(regexp_extract_inner(&[values, invalid, idx]).is_err());
        Ok(())
    }

    #[test]
    fn extract_all_with_column_pattern() -> Result<()> {
        let values = strings(vec![Some("1a2"), Some("3b4"), Some("5c6")]);
        let patterns = strings(vec![Some("[0-9]"), Some("[a-z]"), Some("[0-9]")]);
        let idx: ArrayRef = Arc::new(Int64Array::from(vec![0i64, 0, 0]));
        let output = regexp_extract_all_inner(&[values, patterns, idx])?;
        let output = output
            .as_any()
            .downcast_ref::<ListArray>()
            .expect("list output");
        let digits = output.value(0);
        let digits = digits
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("string matches");
        assert_eq!(
            (digits.len(), digits.value(0), digits.value(1)),
            (2, "1", "2")
        );
        let letters = output.value(1);
        let letters = letters
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("string matches");
        assert_eq!((letters.len(), letters.value(0)), (1, "b"));
        // Row 2 reuses "[0-9]" after row 0 compiled it: the memoized regex
        // must extract exactly as a fresh compile would.
        let reused = output.value(2);
        let reused = reused
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("string matches");
        assert_eq!(
            (reused.len(), reused.value(0), reused.value(1)),
            (2, "5", "6")
        );
        Ok(())
    }

    /// The plain-regex fast path extracts exactly what the fancy-regex path does, and patterns
    /// it cannot take (lookaround, empty matches) still go the fancy-regex way.
    #[test]
    fn extract_all_fast_path_matches_fancy() -> Result<()> {
        let texts = vec![
            Some("Auto-vacuum on table 15: status DONE, x2 \u{e9}t\u{e9} a_b"),
            None,
            Some(""),
            Some("line1\nline2\r\nline3 \u{2028} 42abc"),
        ];
        let patterns = [
            "[a-z0-9]+",
            "[0-9]",
            "\\w+",
            "(?i)ab",
            "[a-z]+(?=1)",
            "a*",
            "(?m)^l\\w+$",
        ];
        for pattern in patterns {
            let output = regexp_extract_all_inner(&[
                strings(texts.clone()),
                strings(vec![Some(pattern)]),
                Arc::new(Int64Array::from(vec![0i64])),
            ])?;
            let output = output
                .as_any()
                .downcast_ref::<ListArray>()
                .expect("list output");
            let regex = parse_regex(SparkRegexpExtractAll::NAME, pattern)?;
            for (i, text) in texts.iter().enumerate() {
                match text {
                    None => assert!(output.is_null(i), "{pattern} row {i}"),
                    Some(text) => {
                        let got = output.value(i);
                        let got = got
                            .as_any()
                            .downcast_ref::<StringArray>()
                            .expect("string matches");
                        let got: Vec<Option<String>> =
                            got.iter().map(|m| m.map(str::to_string)).collect();
                        let want =
                            extract_all_matches(SparkRegexpExtractAll::NAME, text, &regex, 0)?;
                        assert_eq!(got, want, "{pattern} row {i}");
                    }
                }
            }
        }
        // The simple patterns above must take the fast path, not only match its output.
        for fast in ["[a-z0-9]+", "[0-9]", "\\w+", "(?i)ab"] {
            assert!(plain_regex(fast).is_some(), "{fast}");
        }
        assert!(plain_regex("[a-z]+(?=1)").is_none());
        assert!(plain_regex("a*").is_none());
        // Java possessive quantifiers must stay on fancy-regex.
        for possessive in ["\\w++\\d", "a*+b", "a?+b", "a{1,2}+b"] {
            assert!(plain_regex(possessive).is_none(), "{possessive}");
        }
        Ok(())
    }

    #[test]
    fn extract_java_line_terminators() -> Result<()> {
        for terminator in ["\n", "\r", "\r\n", "\u{85}", "\u{2028}", "\u{2029}"] {
            let value = format!("a{terminator}b");
            let regex = parse_regex(SparkRegexpExtractAll::NAME, "(?m)^(.)$")?;
            assert_eq!(
                extract_all_matches(SparkRegexpExtractAll::NAME, &value, &regex, 1)?,
                vec![Some("a".to_string()), Some("b".to_string())]
            );
            let regex = parse_regex(SparkRegexpExtract::NAME, "^(.)$")?;
            assert_eq!(
                extract_first_match(
                    SparkRegexpExtract::NAME,
                    &format!("a{terminator}"),
                    &regex,
                    1
                )?,
                "a"
            );
            let regex = parse_regex(SparkRegexpExtractAll::NAME, "(?s)(.)")?;
            assert_eq!(
                extract_all_matches(SparkRegexpExtractAll::NAME, &value, &regex, 1)?.len(),
                value.chars().count()
            );
        }
        let regex = parse_regex(SparkRegexpExtractAll::NAME, "(a*)")?;
        assert_eq!(
            extract_all_matches(SparkRegexpExtractAll::NAME, "a", &regex, 1)?,
            vec![Some("a".to_string()), Some(String::new())]
        );
        assert_eq!(
            coerce_regexp_extract_types(
                SparkRegexpExtract::NAME,
                &[DataType::Utf8View, DataType::Utf8View]
            )?,
            vec![DataType::Utf8, DataType::Utf8]
        );
        Ok(())
    }
}
