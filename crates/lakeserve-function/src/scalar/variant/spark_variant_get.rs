use std::sync::Arc;

/// [Credit]: <https://github.com/datafusion-contrib/datafusion-variant/blob/main/src/variant_get.rs>
use arrow_schema::{DataType, Field, FieldRef};
use chumsky::prelude::*;
use datafusion::arrow::array::{Array, ArrayRef, new_null_array};
use datafusion::arrow::compute::take;
use datafusion::arrow::datatypes::TimeUnit;
use datafusion_common::{Result, ScalarValue, exec_err, plan_err};
use datafusion_expr::{
    ColumnarValue, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    Volatility, lit,
};
use lakeserve_common_datafusion::variant::{
    VARIANT_VALUE_FIELD_NAME, is_marked_variant_storage_type, variant_metadata_field,
};
use parquet_variant::{VariantPath, VariantPathElement};
use parquet_variant_compute::{
    GetOptions, VariantArray, VariantType, unshred_variant, variant_get,
};

use crate::error::{generic_exec_err, invalid_arg_count_exec_err, unsupported_data_type_exec_err};
use crate::functions_utils::evaluate_by_name;
use crate::scalar::text_format::{SchemaReader, parse_ddl_type};
use crate::scalar::variant::utils::helper::{try_field_as_variant_array, try_parse_string_scalar};
use crate::scalar::variant::variant_cast::VariantCast;

/// The type that Spark's name for one tells, and `None` for a variant.
pub fn parse_variant_get_type(name: &str, session_timezone: &str) -> Result<Option<DataType>> {
    if name.trim().eq_ignore_ascii_case("variant") {
        return Ok(None);
    }
    parse_ddl_type(name, session_timezone, SchemaReader::Json).map(Some)
}

/// The field of `variant_get(variant, path)`, which is a variant, or with the type of its NULL.
fn return_field_for_variant_get(name: &str, args: &ReturnFieldArgs) -> Result<FieldRef> {
    if let Some(target) = args.arg_fields.get(2) {
        return Ok(Arc::new(Field::new(name, target.data_type().clone(), true)));
    }
    // Use Binary (not BinaryView) for PySpark compatibility.
    let variant_struct = DataType::Struct(
        vec![
            Field::new(VARIANT_VALUE_FIELD_NAME, DataType::Binary, true),
            variant_metadata_field(DataType::Binary, false),
        ]
        .into(),
    );
    let field = Field::new(name, variant_struct, true).with_extension_type(VariantType);
    Ok(Arc::new(field))
}

/// Shared invoke logic for `variant_get` / `try_variant_get`.
fn invoke_variant_get(args: ScalarFunctionArgs, name: &str, safe: bool) -> Result<ColumnarValue> {
    let [variants, paths, ..] = args.args.as_slice() else {
        return exec_err!("{name} takes a variant and a path");
    };
    let variant_field = args.arg_fields[0].as_ref();
    try_field_as_variant_array(variant_field)?;
    let is_scalar = matches!(
        (variants, paths),
        (ColumnarValue::Scalar(_), ColumnarValue::Scalar(_))
    );
    let rows = if is_scalar { 1 } else { args.number_rows };
    let to = args.return_field.as_ref();
    let timezone = match args.args.get(3) {
        Some(ColumnarValue::Scalar(timezone)) => timezone.try_as_str().flatten(),
        _ => None,
    };
    let cast = VariantCast {
        strict: !safe,
        timezone: Arc::from(timezone.unwrap_or("UTC")),
    };
    let variants = variants.to_array(rows)?;
    let values = if variants.data_type().is_null() {
        new_null_array(to.data_type(), rows)
    } else {
        match paths {
            ColumnarValue::Scalar(path) => match try_parse_string_scalar(path)? {
                Some(path) => get_path(&variants, path, name, &cast, to)?,
                None => new_null_array(to.data_type(), rows),
            },
            ColumnarValue::Array(paths) => {
                evaluate_by_name(paths, to.data_type(), |path, rows| {
                    get_path(&take(&variants, rows, None)?, path, name, &cast, to)
                })?
            }
        }
    };
    Ok(if is_scalar {
        ColumnarValue::Scalar(ScalarValue::try_from_array(&values, 0)?)
    } else {
        ColumnarValue::Array(values)
    })
}

/// The value at `path` of each variant, as one of the type of `to`.
fn get_path(
    variants: &ArrayRef,
    path: &str,
    name: &str,
    cast: &VariantCast,
    to: &Field,
) -> Result<ArrayRef> {
    let path = spark_path_to_variant_path(path, name)?;
    let values = if path.is_empty() {
        VariantArray::try_new(variants)?
    } else {
        let values = variant_get(variants, GetOptions::new_with_path(path))?;
        // If no variant has the path, the values have no type.
        if values.data_type().is_null() {
            return Ok(new_null_array(to.data_type(), values.len()));
        }
        VariantArray::try_new(&values)?
    };
    let values = unshred_variant(&values)?;
    cast.cast(&values.iter().collect::<Vec<_>>(), to)
}

/// Spark-compatible `variant_get(variant, path, type)` / `try_variant_get` function, and the cast of
/// a variant to another type.
///
/// Extracts a value from a Variant column at the given JSON path and casts it
/// to the specified type. `try_variant_get` returns NULL instead of error on cast failure.
///
/// The arguments are the variant, the path and, for a type other than a variant, a NULL of the type
/// and the session's time zone.
///
/// Reference: <https://spark.apache.org/docs/latest/api/sql/index.html#variant_get>
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkVariantGet {
    signature: Signature,
    safe: bool,
}

impl SparkVariantGet {
    pub fn new(safe: bool) -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
            safe,
        }
    }

    pub fn safe(&self) -> bool {
        self.safe
    }

    /// The value at `path` of `variant`, as a `to` if there is one.
    pub fn get(
        variant: Expr,
        path: Expr,
        to: Option<&DataType>,
        session_timezone: &str,
        safe: bool,
    ) -> Result<Expr> {
        let mut arguments = vec![variant, path];
        if let Some(to) = to {
            if !is_target(to) {
                return plan_err!("cannot cast a VARIANT to {to}");
            }
            arguments.push(lit(ScalarValue::try_from(to)?));
            arguments.push(lit(session_timezone));
        }
        Ok(ScalarUDF::from(Self::new(safe)).call(arguments))
    }
}

impl ScalarUDFImpl for SparkVariantGet {
    fn name(&self) -> &str {
        if self.safe {
            "try_variant_get"
        } else {
            "variant_get"
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        datafusion_common::internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        return_field_for_variant_get(self.name(), &args)
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        if arg_types.len() != 2 && arg_types.len() != 4 {
            return Err(invalid_arg_count_exec_err(
                self.name(),
                (2, 4),
                arg_types.len(),
            ));
        }
        let mut result = vec![arg_types[0].clone()];
        // Coerce path to Utf8
        result.push(match &arg_types[1] {
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => arg_types[1].clone(),
            DataType::Null => DataType::Utf8,
            _ => {
                return Err(unsupported_data_type_exec_err(
                    self.name(),
                    "string",
                    &arg_types[1],
                ));
            }
        });
        result.extend_from_slice(&arg_types[2..]);
        Ok(result)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        invoke_variant_get(args, self.name(), self.safe)
    }
}

/// Whether Spark casts a variant to the type.
fn is_target(data_type: &DataType) -> bool {
    match data_type {
        data_type if is_marked_variant_storage_type(data_type) => true,
        DataType::Boolean
        | DataType::Binary
        | DataType::Date32
        | DataType::Timestamp(TimeUnit::Microsecond, _) => true,
        DataType::List(field) => is_target(field.data_type()),
        DataType::Map(entries, _) => match entries.data_type() {
            DataType::Struct(fields) => {
                fields[0].data_type().is_string() && is_target(fields[1].data_type())
            }
            _ => false,
        },
        DataType::Struct(fields) => fields.iter().all(|field| is_target(field.data_type())),
        data_type => data_type.is_numeric() || data_type.is_string(),
    }
}

fn spark_path_to_variant_path(path: &str, name: &str) -> Result<VariantPath<'static>> {
    spark_variant_path_parser()
        .parse(path)
        .into_result()
        .map_err(|errors| {
            let details = errors
                .into_iter()
                .map(|e| e.to_string())
                .collect::<Vec<_>>()
                .join(", ");

            generic_exec_err(
                name,
                &format!("'{path}' is not a valid variant extraction path: {details}"),
            )
        })
}

fn quoted_field_name<'src>(
    quote: char,
) -> impl Parser<'src, &'src str, String, extra::Err<Rich<'src, char>>> + Copy {
    let escaped_char = just('\\').ignore_then(any());
    let regular_char = none_of([quote, '\\']);

    just(quote)
        .ignore_then(escaped_char.or(regular_char).repeated().collect::<String>())
        .then_ignore(just(quote))
}

fn spark_variant_path_parser<'src>()
-> impl Parser<'src, &'src str, VariantPath<'static>, extra::Err<Rich<'src, char>>> {
    let ident_field_name = none_of(".[")
        .repeated()
        .at_least(1)
        .collect::<String>()
        .map(VariantPathElement::field);

    let single_quoted_field_name = quoted_field_name('\'').map(VariantPathElement::field);
    let double_quoted_field_name = quoted_field_name('"').map(VariantPathElement::field);
    let backtick_quoted_field_name = quoted_field_name('`').map(VariantPathElement::field);

    let field = just('.').ignore_then(choice((
        single_quoted_field_name,
        double_quoted_field_name,
        backtick_quoted_field_name,
        ident_field_name,
    )));

    let bracket_field = just('[')
        .ignore_then(choice((
            single_quoted_field_name,
            double_quoted_field_name,
            backtick_quoted_field_name,
        )))
        .then_ignore(just(']'));

    let index = just('[')
        .ignore_then(text::int(10).try_map(|s: &str, span| {
            s.parse::<usize>()
                .map(VariantPathElement::index)
                .map_err(|e| Rich::custom(span, format!("invalid array index: {e}")))
        }))
        .then_ignore(just(']'));

    just('$')
        .ignore_then(
            choice((field, index, bracket_field))
                .repeated()
                .collect::<Vec<_>>(),
        )
        .then_ignore(end())
        .map(|segments| segments.into_iter().collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn variant_path(elements: Vec<VariantPathElement<'static>>) -> VariantPath<'static> {
        elements.into_iter().collect()
    }

    #[test]
    fn test_spark_variant_path_parser_accepts_valid_paths() -> Result<()> {
        assert_eq!(
            spark_path_to_variant_path("$", "variant_get")?,
            variant_path(vec![])
        );
        assert_eq!(
            spark_path_to_variant_path("$.a", "variant_get")?,
            variant_path(vec![VariantPathElement::field("a".to_string())])
        );
        assert_eq!(
            spark_path_to_variant_path("$.a[0]", "variant_get")?,
            variant_path(vec![
                VariantPathElement::field("a".to_string()),
                VariantPathElement::index(0),
            ])
        );
        assert_eq!(
            spark_path_to_variant_path("$[0]", "variant_get")?,
            variant_path(vec![VariantPathElement::index(0)])
        );
        assert_eq!(
            spark_path_to_variant_path("$.a.b.c", "variant_get")?,
            variant_path(vec![
                VariantPathElement::field("a".to_string()),
                VariantPathElement::field("b".to_string()),
                VariantPathElement::field("c".to_string()),
            ])
        );
        assert_eq!(
            spark_path_to_variant_path("$.a[0].b", "variant_get")?,
            variant_path(vec![
                VariantPathElement::field("a".to_string()),
                VariantPathElement::index(0),
                VariantPathElement::field("b".to_string()),
            ])
        );
        Ok(())
    }

    #[test]
    fn test_spark_variant_path_parser_accepts_quoted_field_names() -> Result<()> {
        assert_eq!(
            spark_path_to_variant_path("$.`a-b`", "variant_get")?,
            variant_path(vec![VariantPathElement::field("a-b".to_string())])
        );
        assert_eq!(
            spark_path_to_variant_path("$['a-b']", "variant_get")?,
            variant_path(vec![VariantPathElement::field("a-b".to_string())])
        );
        assert_eq!(
            spark_path_to_variant_path("$[\"a-b\"]", "variant_get")?,
            variant_path(vec![VariantPathElement::field("a-b".to_string())])
        );
        Ok(())
    }

    #[test]
    fn test_spark_variant_path_parser_keeps_quoted_dot_as_single_field() -> Result<()> {
        assert_eq!(
            spark_path_to_variant_path("$['a.b']", "variant_get")?,
            variant_path(vec![VariantPathElement::field("a.b".to_string())])
        );
        Ok(())
    }

    #[test]
    fn test_spark_variant_path_parser_keeps_quoted_brackets_as_single_field() -> Result<()> {
        assert_eq!(
            spark_path_to_variant_path("$['a[0]']", "variant_get")?,
            variant_path(vec![VariantPathElement::field("a[0]".to_string())])
        );
        Ok(())
    }

    #[test]
    fn test_spark_variant_path_parser_rejects_invalid_paths() -> Result<()> {
        assert!(spark_path_to_variant_path("$a[0]", "variant_get").is_err());
        assert!(spark_path_to_variant_path("$.", "variant_get").is_err());
        assert!(spark_path_to_variant_path("a[0]", "variant_get").is_err());
        assert!(spark_path_to_variant_path("$.a[]", "variant_get").is_err());
        Ok(())
    }

    #[test]
    fn test_spark_variant_path_parser_accepts_escaped_double_quote() -> Result<()> {
        assert_eq!(
            spark_path_to_variant_path("$[\"a\\\"b\"]", "variant_get")?,
            variant_path(vec![VariantPathElement::field("a\"b".to_string())])
        );
        Ok(())
    }

    #[test]
    fn test_spark_variant_path_parser_accepts_escaped_single_quote() -> Result<()> {
        assert_eq!(
            spark_path_to_variant_path("$['a\\'b']", "variant_get")?,
            variant_path(vec![VariantPathElement::field("a'b".to_string())])
        );
        Ok(())
    }

    #[test]
    fn test_spark_variant_path_parser_accepts_escaped_backtick() -> Result<()> {
        assert_eq!(
            spark_path_to_variant_path("$.`a\\`b`", "variant_get")?,
            variant_path(vec![VariantPathElement::field("a`b".to_string())])
        );
        Ok(())
    }

    #[test]
    fn test_spark_variant_path_parser_accepts_escaped_backslash() -> Result<()> {
        assert_eq!(
            spark_path_to_variant_path("$[\"a\\\\b\"]", "variant_get")?,
            variant_path(vec![VariantPathElement::field("a\\b".to_string())])
        );
        Ok(())
    }
}
