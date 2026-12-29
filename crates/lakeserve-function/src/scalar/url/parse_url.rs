use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, StringBuilder, StringViewArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::{Result, exec_err, internal_err, plan_err};
use datafusion_expr::function::Hint;
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use fancy_regex::Regex;

use super::java_uri::JavaUri;
use crate::functions_utils::{StrMemo, make_scalar_function};
use crate::scalar::string::java_regex;

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct ParseUrl {
    signature: Signature,
}

impl Default for ParseUrl {
    fn default() -> Self {
        Self::new()
    }
}

impl ParseUrl {
    pub fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for ParseUrl {
    fn name(&self) -> &str {
        "parse_url"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    /// Spark: `ParseUrl.nullable = true`, unconditional (class body, beats `RuntimeReplaceable`).
    /// <https://github.com/apache/spark/blob/v4.2.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/urlExpressions.scala#L221>
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let arg_types = args
            .arg_fields
            .iter()
            .map(|f| f.data_type().clone())
            .collect::<Vec<_>>();
        let data_type = parse_url_return_type(self.name(), &arg_types)?;
        Ok(Arc::new(Field::new(self.name(), data_type, true)))
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        match arg_types.len() {
            2 | 3
                if arg_types
                    .iter()
                    .all(|dt| is_string_type(dt) || dt == &DataType::Null) =>
            {
                Ok(arg_types
                    .iter()
                    .map(|dt| {
                        if matches!(dt, DataType::Null) {
                            DataType::Utf8
                        } else {
                            dt.clone()
                        }
                    })
                    .collect())
            }
            2 | 3 => plan_err!(
                "`{}` expects STRING arguments, got {:?}",
                &self.name(),
                arg_types
            ),
            _ => plan_err!(
                "`{}` expects 2 or 3 arguments, got {}",
                &self.name(),
                arg_types.len()
            ),
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs { args, .. } = args;
        invoke_parse_url(&args, false)
    }
}

pub(crate) fn parse_url_return_type(name: &str, arg_types: &[DataType]) -> Result<DataType> {
    if arg_types.len() < 2 || arg_types.len() > 3 {
        return plan_err!(
            "{name} expects 2 or 3 arguments, but got {}",
            arg_types.len()
        );
    }
    // The return type should match the largest size datatype
    match arg_types.len() {
        2 | 3 if arg_types.iter().all(is_string_type) => {
            if arg_types
                .iter()
                .any(|arg| matches!(arg, DataType::LargeUtf8))
            {
                Ok(DataType::LargeUtf8)
            } else {
                Ok(DataType::Utf8)
            }
        }
        2 | 3 => plan_err!("`{name}` expects STRING arguments, got {arg_types:?}"),
        _ => plan_err!("`{name}` expects 2 or 3 arguments, got {}", arg_types.len()),
    }
}

fn is_string_type(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8
    )
}

/// The part of a URL with this name, which has to be in upper case.
fn part_of<'a>(uri: &JavaUri<'a>, name: &str) -> Option<&'a str> {
    match name {
        "HOST" => uri.host,
        "PATH" => uri.path,
        "QUERY" => uri.query,
        "REF" => uri.fragment,
        "PROTOCOL" => uri.scheme,
        "FILE" => uri.file,
        "AUTHORITY" => uri.authority,
        "USERINFO" => uri.user_info,
        _ => None,
    }
}

/// A parameter of a query. Spark puts its name into a regular expression as it is.
enum Parameter {
    Text(String),
    Pattern(Box<Regex>),
}

impl Parameter {
    fn new(name: &str) -> Result<Self> {
        if name.contains(|c| r"\.[]{}()*+-?^$|".contains(c)) {
            let pattern = java_regex::compile(&format!("(&|^){name}=([^&]*)"))?;
            return Ok(Self::Pattern(Box::new(pattern)));
        }
        Ok(Self::Text(format!("{name}=")))
    }

    /// The value of the first parameter with this name.
    fn value<'a>(&self, query: &'a str) -> Result<Option<&'a str>> {
        match self {
            Self::Text(name) => {
                let starts =
                    std::iter::once(0).chain(query.match_indices('&').map(|(at, _)| at + 1));
                Ok(starts
                    .filter_map(|start| query.get(start..)?.strip_prefix(name.as_str()))
                    .map(|value| value.split('&').next().unwrap_or_default())
                    .next())
            }
            Self::Pattern(pattern) => {
                let captures = java_regex::captures_iter(pattern, query)
                    .next()
                    .transpose()?;
                let value = captures.and_then(|found| Some(found.get(2)?.range()));
                Ok(value.and_then(|range| query.get(range)))
            }
        }
    }
}

/// Evaluates `parse_url`, or if `is_try` the `try_parse_url` that returns NULL for an invalid URL.
pub(super) fn invoke_parse_url(args: &[ColumnarValue], is_try: bool) -> Result<ColumnarValue> {
    // The part and the parameter are most often literals, which are read once.
    let hints = vec![Hint::Pad, Hint::AcceptsSingular, Hint::AcceptsSingular];
    make_scalar_function(move |args| parse_urls(args, is_try), hints)(args)
}

fn parse_urls(args: &[ArrayRef], is_try: bool) -> Result<ArrayRef> {
    let (urls, parts, names) = match args {
        [urls, parts] => (urls, parts, None),
        [urls, parts, names] => (urls, parts, Some(names)),
        _ => {
            return exec_err!(
                "`parse_url` expects 2 or 3 arguments, but got {}",
                args.len()
            );
        }
    };
    let types = args
        .iter()
        .map(|arg| arg.data_type().clone())
        .collect::<Vec<_>>();
    let data_type = parse_url_return_type("parse_url", &types)?;
    let views = |array: &ArrayRef| cast(array, &DataType::Utf8View);
    let (urls, parts) = (views(urls)?, views(parts)?);
    let (urls, parts) = (urls.as_string_view(), parts.as_string_view());
    let names = names.map(views).transpose()?;
    let names = names.as_ref().map(|names| names.as_string_view());
    let at = |array: &StringViewArray, row: usize| if array.len() == 1 { 0 } else { row };

    let mut parameters = StrMemo::new();
    let mut values = StringBuilder::with_capacity(urls.len(), 0);
    for row in 0..urls.len() {
        let part_row = at(parts, row);
        if urls.is_null(row) || parts.is_null(part_row) {
            values.append_null();
            continue;
        }
        let name = parts.value(part_row);
        let parameter = match names {
            None => None,
            // Only a query has parameters, and Spark does not read the URL for another part.
            Some(names) if names.is_null(at(names, row)) || name != "QUERY" => {
                values.append_null();
                continue;
            }
            Some(names) => {
                let parameter = names.value(at(names, row));
                Some(parameters.get_or_try_insert_ref(parameter, Parameter::new)?)
            }
        };
        let url = urls.value(row);
        let Some(uri) = JavaUri::parse(url) else {
            if is_try {
                values.append_null();
                continue;
            }
            return exec_err!(
                "[INVALID_URL] The url is invalid: {url}. Use \"try_parse_url\" to tolerate invalid URL and return NULL instead."
            );
        };
        let value = part_of(&uri, name);
        values.append_option(match (parameter, value) {
            (Some(parameter), Some(query)) => parameter.value(query)?,
            (_, value) => value,
        });
    }
    let values: ArrayRef = Arc::new(values.finish());
    Ok(cast(&values, &data_type)?)
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::StringArray;
    use datafusion::common::cast::as_string_array;

    use super::*;

    fn parse(url: &str, names: &[&str]) -> Result<Vec<Option<String>>> {
        let url: ArrayRef = Arc::new(StringArray::from(vec![url; names.len()]));
        let names: ArrayRef = Arc::new(StringArray::from(names.to_vec()));
        let values = parse_urls(&[url, names], false)?;
        Ok(as_string_array(&values)?
            .iter()
            .map(|value| value.map(str::to_string))
            .collect())
    }

    #[test]
    fn parts_are_as_written() -> Result<()> {
        let names = [
            "HOST",
            "PATH",
            "QUERY",
            "REF",
            "PROTOCOL",
            "FILE",
            "AUTHORITY",
            "USERINFO",
            "host",
        ];
        let some = |text: &str| Some(text.to_string());
        assert_eq!(
            parse("HTTP://u:p@Example.com:80/a/../b?q=%20+#Ref", &names)?,
            [
                some("Example.com"),
                some("/a/../b"),
                some("q=%20+"),
                some("Ref"),
                some("HTTP"),
                some("/a/../b?q=%20+"),
                some("u:p@Example.com:80"),
                some("u:p"),
                None
            ]
        );
        assert_eq!(
            parse("http://a_b.com", &["HOST", "AUTHORITY"])?,
            [None, some("a_b.com")]
        );
        assert_eq!(
            parse("mailto:a@b.com", &["PATH", "PROTOCOL"])?,
            [None, some("mailto")]
        );
        assert!(parse("http://a.com/b c", &["HOST"]).is_err());
        Ok(())
    }
}
