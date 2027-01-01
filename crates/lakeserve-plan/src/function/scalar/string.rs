use std::sync::Arc;

use datafusion::arrow::datatypes::DataType;
use datafusion::functions::expr_fn;
use datafusion_common::{DFSchema, ScalarValue};
use datafusion_expr::{
    ExprSchemable, HigherOrderUDF, Operator, ScalarUDF, ScalarUDFImpl, binary_expr, cast, expr,
    lit, try_cast, when,
};
use datafusion_spark::function::math::expr_fn as math_fn;
use datafusion_spark::function::string::elt::SparkElt;
use datafusion_spark::function::string::expr_fn as string_fn;
use datafusion_spark::function::string::format_string::FormatStringFunc;
use datafusion_spark::function::string::length::SparkLengthFunc;
use lakeserve_common_datafusion::type_name::spark_type_to_string;
use lakeserve_common_datafusion::utils::items::ItemTaker;
use lakeserve_function::scalar::spark_cast::{SparkCast, SparkCastMode};
use lakeserve_function::scalar::spark_to_string::SparkToUtf8;
use lakeserve_function::scalar::string::format_number::FormatNumber;
use lakeserve_function::scalar::string::has_token::HasToken;
use lakeserve_function::scalar::string::levenshtein::Levenshtein;
use lakeserve_function::scalar::string::make_valid_utf8::MakeValidUtf8;
use lakeserve_function::scalar::string::randstr::Randstr;
use lakeserve_function::scalar::string::soundex::Soundex;
use lakeserve_function::scalar::string::spark_base64::{SparkBase64, SparkUnbase64};
use lakeserve_function::scalar::string::spark_binary_pad::SparkBinaryPad;
use lakeserve_function::scalar::string::spark_binary_substring::SparkBinarySubstring;
use lakeserve_function::scalar::string::spark_chr::SparkChr;
use lakeserve_function::scalar::string::spark_concat_ws::SparkConcatWs;
use lakeserve_function::scalar::string::spark_encode_decode::{SparkDecode, SparkEncode};
use lakeserve_function::scalar::string::spark_initcap::SparkInitcap;
use lakeserve_function::scalar::string::spark_length::{SparkBitLength, SparkOctetLength};
use lakeserve_function::scalar::string::spark_mask::SparkMask;
use lakeserve_function::scalar::string::spark_overlay::SparkOverlay;
use lakeserve_function::scalar::string::spark_quote::SparkQuote;
use lakeserve_function::scalar::string::spark_regex::{SparkRegex, SparkRegexKind};
use lakeserve_function::scalar::string::spark_regexp_extract_all::{
    SparkRegexpExtract, SparkRegexpExtractAll,
};
use lakeserve_function::scalar::string::spark_regexp_instr::SparkRegexpInstr;
use lakeserve_function::scalar::string::spark_sentences::SparkSentences;
use lakeserve_function::scalar::string::spark_split::SparkSplit;
use lakeserve_function::scalar::string::spark_to_binary::{SparkToBinary, SparkTryToBinary};
use lakeserve_function::scalar::string::spark_to_char::SparkToChar;
use lakeserve_function::scalar::string::spark_to_number::SparkToNumber;

use crate::error::{PlanError, PlanResult};
use crate::function::common::{ScalarFunction, ScalarFunctionInput, require_constant};
use crate::function::scalar::datetime::date_format;
use crate::function::scalar::lambda::lambda_with_fresh_parameter;

fn regexp_instr(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let (string, pattern, index) = match input.arguments.len() {
        2 => {
            let (string, pattern) = input.arguments.two()?;
            (string, pattern, lit(0i32))
        }
        3 => input.arguments.three()?,
        _ => {
            return Err(PlanError::analysis(
                "regexp_instr requires 2 or 3 arguments",
            ));
        }
    };
    let schema = input.function_context.schema;
    for arg in [&string, &pattern] {
        if arg.get_type(schema)?.is_nested() {
            return Err(PlanError::analysis(
                "regexp_instr requires string arguments",
            ));
        }
    }
    let index_type = index.get_type(schema)?;
    if !(index_type.is_numeric() || index_type.is_string() || index_type.is_null()) {
        return Err(PlanError::analysis(
            "regexp_instr requires an integer index",
        ));
    }
    let ansi_mode = input.function_context.plan_config.ansi_mode;
    let index = if index_type.is_string() && !ansi_mode {
        SparkCast::cast(index, &index_type, &DataType::Int32, SparkCastMode::Legacy)?
    } else {
        // ANSI conversion is deferred until the search arguments are evaluated.
        // Non-ANSI numeric narrowing preserves NULLs, and the converted value is unused.
        index
    };
    Ok(expr::Expr::HigherOrderFunction(
        expr::HigherOrderFunction::new(
            Arc::new(HigherOrderUDF::new_from_impl(SparkRegexpInstr::new(
                ansi_mode,
            ))),
            vec![
                cast(string, DataType::Utf8),
                cast(pattern, DataType::Utf8),
                lambda_with_fresh_parameter(index, "_regexp_instr")?,
            ],
        ),
    ))
}

fn substr(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let ScalarFunctionInput {
        mut arguments,
        function_context,
    } = input;
    let length_opt = (arguments.len() == 3).then(|| arguments.pop()).flatten();
    let (string, position) = arguments
        .two()
        .map_err(|_| PlanError::invalid("substr requires 2 or 3 arguments"))?;
    if is_binary(&string, function_context.schema)? {
        return Ok(binary_substring(string, position, length_opt));
    }
    let string = cast_to_logical_string_or_try(string, function_context.schema, false)?;
    // Spark uses 1-based indexing, but treats pos=0 the same as pos=1 (start of string).
    // For negative positions, Spark counts from the end of the string.
    // DataFusion follows the SQL standard where pos=0 reduces the effective length by 1,
    // and pos<0 reduces even more. We convert Spark's semantics to DataFusion's:
    // - pos > 0: use as-is (1-based from start)
    // - pos = 0: use 1 (same behavior as pos=1 in Spark)
    // - pos < 0: count from the end, keeping a start before the string so that
    //   the requested interval ends at the right character.
    // For literal positive positions (the common case), we skip the CASE WHEN to keep plans clean.
    let position = match &position {
        expr::Expr::Literal(ScalarValue::Int64(Some(n)), _) if *n > 0 => position,
        expr::Expr::Literal(ScalarValue::Int32(Some(n)), _) if *n > 0 => position,
        expr::Expr::Literal(ScalarValue::Int64(Some(0)), _)
        | expr::Expr::Literal(ScalarValue::Int32(Some(0)), _) => lit(1i64),
        _ => when(position.clone().gt(lit(0i64)), position.clone())
            .when(position.clone().eq(lit(0i64)), lit(1i64))
            .otherwise(
                cast(expr_fn::char_length(string.clone()), DataType::Int64) + position + lit(1i64),
            )?,
    };
    let substr_res = match length_opt {
        Some(length) => {
            // An empty interval yields an empty string. A null length propagates.
            let length = match &length {
                expr::Expr::Literal(ScalarValue::Int32(Some(n)), _) => lit(i64::from((*n).max(0))),
                expr::Expr::Literal(ScalarValue::Int64(Some(n)), _) => lit((*n).max(0)),
                _ => {
                    let length = cast(length, DataType::Int64);
                    when(length.clone().lt(lit(0i64)), lit(0i64)).otherwise(length)?
                }
            };
            expr_fn::substring(string, position, length)
        }
        None => expr_fn::substr(string, position),
    };
    // TODO: Spark client throws "UNEXPECTED EXCEPTION: ArrowInvalid('Unrecognized type: 24')"
    //  when the return type is Utf8View.
    Ok(cast(substr_res, DataType::Utf8))
}

/// Spark's `decode`: `decode(bytes, charset)` decodes; `decode(expr, search, result, ...[,
/// default])` gives the result of the first search equal to `expr`, NULL matching NULL.
fn decode(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let mut arguments = input.arguments;
    if arguments.len() <= 2 {
        return Ok(ScalarUDF::from(SparkDecode::new()).call(arguments));
    }
    let default = arguments
        .len()
        .is_multiple_of(2)
        .then(|| arguments.pop())
        .flatten();
    let value = arguments.remove(0);
    let (branches, _) = arguments.as_chunks::<2>();
    let matches = |search: &expr::Expr| {
        binary_expr(value.clone(), Operator::IsNotDistinctFrom, search.clone())
    };
    let Some(([search, result], rest)) = branches.split_first() else {
        return Err(PlanError::invalid("decode requires a search and a result"));
    };
    if default.is_none() {
        // Spark's default is a NULL of type STRING, which has no type in common with these.
        let schema = input.function_context.schema;
        for [_, result] in branches {
            let data_type = result.get_type(schema)?;
            if data_type.is_nested() {
                return Err(PlanError::AnalysisError(format!(
                    "[DATATYPE_MISMATCH.DATA_DIFF_TYPES] Cannot resolve \"decode\" due to data type mismatch: Input to `decode` should all be the same type, but it's [\"{}\", \"STRING\"].",
                    spark_type_to_string(&data_type)?.to_uppercase()
                )));
            }
        }
    }
    let mut case = when(matches(search), result.clone());
    for [search, result] in rest {
        case.when(matches(search), result.clone());
    }
    Ok(match default {
        Some(default) => case.otherwise(default)?,
        None => case.end()?,
    })
}

fn is_binary(value: &expr::Expr, schema: &DFSchema) -> PlanResult<bool> {
    Ok(matches!(
        value.get_type(schema)?,
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView
    ))
}

/// Spark's `substring` of a BINARY, which slices bytes and gives a BINARY.
fn binary_substring(
    bytes: expr::Expr,
    position: expr::Expr,
    length: Option<expr::Expr>,
) -> expr::Expr {
    ScalarUDF::from(SparkBinarySubstring::new())
        .call([bytes, position].into_iter().chain(length).collect())
}

/// Spark's `collate(value, name)` (`value COLLATE name`): strings here compare by bytes, which is
/// Spark's default collation, `UTF8_BINARY`, and no other.
fn collate(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let (value, name) = input.arguments.two()?;
    let expr::Expr::Literal(name, _) = name else {
        return Err(PlanError::invalid(
            "collate: the collation must be a string literal",
        ));
    };
    let name = name.try_as_str().flatten().unwrap_or_default();
    if !name.eq_ignore_ascii_case("UTF8_BINARY") {
        return Err(PlanError::unsupported(format!(
            "collation {name}: only UTF8_BINARY is supported"
        )));
    }
    cast_to_logical_string_or_try(value, input.function_context.schema, false)
}

/// Spark's `collation(value)`: the collation of a string, always `UTF8_BINARY` here.
fn collation(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let value = input.arguments.one()?;
    match value.get_type(input.function_context.schema)? {
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Null => {
            Ok(lit("SYSTEM.BUILTIN.UTF8_BINARY"))
        }
        other => Err(PlanError::AnalysisError(format!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] collation requires a STRING, not {other}"
        ))),
    }
}

/// Spark's `lpad` and `rpad`: of a BINARY, they pad bytes, with a zero byte unless given a pad.
fn pad(input: ScalarFunctionInput, left: bool) -> PlanResult<expr::Expr> {
    let ScalarFunctionInput {
        mut arguments,
        function_context,
    } = input;
    let binary = match arguments.first() {
        Some(value) => is_binary(value, function_context.schema)?,
        None => false,
    };
    if binary {
        if arguments.len() == 2 {
            arguments.push(lit(ScalarValue::Binary(Some(vec![0]))));
        }
        let udf = if left {
            SparkBinaryPad::left()
        } else {
            SparkBinaryPad::right()
        };
        return Ok(ScalarUDF::from(udf).call(arguments));
    }
    Ok(if left {
        expr_fn::lpad(arguments)
    } else {
        expr_fn::rpad(arguments)
    })
}

/// Spark's `left`: the first `length` characters of a string, or bytes of a BINARY.
fn left(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let (value, length) = input.arguments.two()?;
    if is_binary(&value, input.function_context.schema)? {
        return Ok(binary_substring(value, lit(1_i64), Some(length)));
    }
    Ok(expr_fn::left(value, count_or_zero(length)?))
}

fn right(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let (value, length) = input.arguments.two()?;
    Ok(expr_fn::right(value, count_or_zero(length)?))
}

/// `count`, or zero for a negative one, for which DataFusion counts from the other end.
fn count_or_zero(count: expr::Expr) -> PlanResult<expr::Expr> {
    if let expr::Expr::Literal(value, _) = &count
        && let ScalarValue::Int64(Some(0..)) = value.cast_to(&DataType::Int64)?
    {
        return Ok(count);
    }
    Ok(when(count.clone().lt(lit(0)), lit(0)).otherwise(count)?)
}

/// Spark's `concat_ws`, which casts the elements of an array to STRING.
fn concat_ws(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;
    let schema = function_context.schema;
    let arguments = arguments
        .into_iter()
        .map(|argument| {
            let from = argument.get_type(schema)?;
            let to = SparkConcatWs::new().coerce_types(&[DataType::Utf8, from.clone()])?;
            match to.into_iter().nth(1) {
                Some(to @ (DataType::List(_) | DataType::LargeList(_))) if to != from => Ok(
                    SparkCast::cast(argument, &from, &to, SparkCastMode::Legacy)?,
                ),
                _ => Ok(argument),
            }
        })
        .collect::<PlanResult<Vec<_>>>()?;
    Ok(ScalarUDF::from(SparkConcatWs::new()).call(arguments))
}

/// Spark's `regexp_replace`, which leaves the text before an optional position as it is.
fn regexp_replace(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let mut arguments = input.arguments;
    let count = arguments.len();
    if !(3..=4).contains(&count) {
        return Err(PlanError::invalid(format!(
            "`regexp_replace` requires 3 or 4 arguments, got {count}"
        )));
    }
    if let Some(position) = arguments.get_mut(3) {
        let is_first = match &*position {
            expr::Expr::Literal(value, _) => match value.cast_to(&DataType::Int64)? {
                ScalarValue::Int64(Some(position)) if position < 1 => {
                    return Err(PlanError::analysis(format!(
                        "[DATATYPE_MISMATCH.VALUE_OUT_OF_RANGE] The position of `regexp_replace` \
                         must be between 1 and 2147483647 (current value = {position})."
                    )));
                }
                position => position == ScalarValue::Int64(Some(1)),
            },
            _ => false,
        };
        if is_first {
            arguments.pop();
        } else {
            *position = cast(position.clone(), DataType::Int32);
        }
    }
    Ok(ScalarUDF::from(SparkRegex::new(SparkRegexKind::Replace)).call(arguments))
}

/// The value at an index that starts with one. Values that are all BINARY give a BINARY.
fn elt(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let schema = input.function_context.schema;
    let elt = ScalarUDF::from(SparkElt::new());
    let (index, values) = input.arguments.at_least_one()?;
    let mut are_binary = !values.is_empty();
    for value in &values {
        are_binary &= value.get_type(schema)? == DataType::Binary;
    }
    if !are_binary {
        return Ok(elt.call([vec![index], values].concat()));
    }
    // The function itself fails or gives NULL for an index without a value.
    let texts = vec![lit(""); values.len()];
    let other = cast(
        elt.call([vec![index.clone()], texts].concat()),
        DataType::Binary,
    );
    let branches = (1_i64..)
        .zip(values)
        .map(|(position, value)| (Box::new(lit(position)), Box::new(value)))
        .collect();
    Ok(expr::Expr::Case(expr::Case::new(
        Some(Box::new(cast(index, DataType::Int64))),
        branches,
        Some(Box::new(other)),
    )))
}

fn position(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let ScalarFunctionInput {
        mut arguments,
        function_context,
    } = input;
    let start_opt = (arguments.len() == 3).then(|| arguments.pop()).flatten();
    let (substr, str) = arguments
        .into_iter()
        .map(|expr| cast_to_logical_string_or_try(expr, function_context.schema, false))
        .collect::<PlanResult<Vec<_>>>()?
        .two()
        .map_err(|_| PlanError::invalid("position requires 2 or 3 arguments"))?;
    Ok(match start_opt {
        Some(start) => {
            let str_from_pos = expr_fn::substr(str, start.clone());
            let pos = expr_fn::strpos(str_from_pos, substr.clone());
            when(start.clone().is_null(), lit(0))
                .when(pos.clone().is_null(), lit(ScalarValue::Int32(None)))
                .when(
                    start.clone().lt_eq(lit(0)).or(pos.clone().eq(lit(0))),
                    lit(0),
                )
                // An empty string is found at the start, wherever the search starts.
                .when(substr.eq(lit("")), lit(1))
                .otherwise(start + pos - lit(1))?
        }
        None => expr_fn::strpos(str, substr),
    })
}

fn space(n: expr::Expr) -> expr::Expr {
    expr_fn::repeat(lit(" "), n)
}

fn replace(mut args: Vec<expr::Expr>) -> PlanResult<expr::Expr> {
    let replacement = (args.len() == 3)
        .then(|| args.pop())
        .flatten()
        .unwrap_or_else(|| lit(""));
    let (str, substr) = args
        .two()
        .map_err(|_| PlanError::invalid("replace requires 2 or 3 arguments"))?;
    Ok(expr_fn::replace(str, substr, replacement))
}

fn lower(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    Ok(expr_fn::lower(validate_utf8(input)?))
}

fn upper(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    Ok(expr_fn::upper(validate_utf8(input)?))
}

fn startswith(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    in_str_str_out_bool(expr_fn::starts_with)(input)
}

fn endswith(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    in_str_str_out_bool(expr_fn::ends_with)(input)
}

fn contains(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    in_str_str_out_bool(expr_fn::contains)(input)
}

/// Spark measures the character length of string data and the byte length of binary data,
/// so binary must reach the function as-is. Any other type is measured as its string form,
/// via the Spark-compatible cast rather than the Arrow one, which renders a timestamp with
/// a time zone suffix. Collections have no string form in Spark and are rejected.
fn length_argument(input: ScalarFunctionInput, name: &str) -> PlanResult<expr::Expr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;
    let arg = arguments.one()?;
    let data_type = arg.get_type(function_context.schema)?;
    match data_type {
        DataType::Utf8
        | DataType::LargeUtf8
        | DataType::Utf8View
        | DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView => Ok(arg),
        DataType::FixedSizeBinary(_) => Ok(cast(arg, DataType::Binary)),
        DataType::Null => Ok(cast(arg, DataType::Utf8)),
        DataType::List(_)
        | DataType::LargeList(_)
        | DataType::ListView(_)
        | DataType::LargeListView(_)
        | DataType::FixedSizeList(_, _)
        | DataType::Struct(_)
        | DataType::Map(_, _)
        | DataType::Union(_, _) => Err(PlanError::invalid(format!(
            "`{name}` does not support {data_type} input"
        ))),
        _ => Ok(SparkToUtf8::udf(None).call(vec![arg])),
    }
}

fn length(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let arg = length_argument(input, "length")?;
    Ok(ScalarUDF::from(SparkLengthFunc::new()).call(vec![arg]))
}

fn bit_length(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let arg = length_argument(input, "bit_length")?;
    Ok(ScalarUDF::from(SparkBitLength::new()).call(vec![arg]))
}

fn octet_length(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let arg = length_argument(input, "octet_length")?;
    Ok(ScalarUDF::from(SparkOctetLength::new()).call(vec![arg]))
}

fn ascii(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    in_str_out_i32(expr_fn::ascii)(input)
}

/// Casts `trim` family arguments to strings as Spark does in both ANSI modes: numbers are
/// formatted and binary values are decoded as UTF-8.
fn trim_arguments(input: ScalarFunctionInput) -> PlanResult<Vec<expr::Expr>> {
    input
        .arguments
        .into_iter()
        .map(|arg| {
            let data_type = arg.get_type(input.function_context.schema)?;
            if data_type.is_numeric() {
                // TODO: Match Spark's scientific notation for floats and non-ANSI decimals
                //  once the shared numeric formatter supports it.
                Ok(SparkToUtf8::udf(None).call(vec![arg]))
            } else if matches!(
                data_type,
                DataType::Binary | DataType::LargeBinary | DataType::BinaryView
            ) {
                Ok(ScalarUDF::from(MakeValidUtf8::new()).call(vec![arg]))
            } else {
                Ok(arg)
            }
        })
        .collect()
}

fn btrim(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    Ok(expr_fn::btrim(trim_arguments(input)?))
}

/// Spark's two-argument `ltrim`, `rtrim` and `trim` take the trim string first.
fn trim_reversed(
    func: impl Fn(Vec<expr::Expr>) -> expr::Expr,
) -> impl Fn(ScalarFunctionInput) -> PlanResult<expr::Expr> {
    move |input: ScalarFunctionInput| Ok(func(trim_arguments(input)?.into_iter().rev().collect()))
}

fn cast_to_logical_string_or_try(
    arg: expr::Expr,
    schema: &DFSchema,
    is_try: bool,
) -> PlanResult<expr::Expr> {
    let data_type = match arg.get_type(schema)? {
        DataType::LargeBinary | DataType::LargeUtf8 => DataType::LargeUtf8,
        DataType::Utf8View => DataType::Utf8View,
        _ => DataType::Utf8,
    };
    Ok(if is_try {
        try_cast(arg, data_type)
    } else {
        cast(arg, data_type)
    })
}

fn validate_utf8_or_try(input: ScalarFunctionInput, is_try: bool) -> PlanResult<expr::Expr> {
    cast_to_logical_string_or_try(
        input.arguments.one()?,
        input.function_context.schema,
        is_try,
    )
}

fn validate_utf8(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    validate_utf8_or_try(input, false)
}

fn try_validate_utf8(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    validate_utf8_or_try(input, true)
}

fn is_valid_utf8(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    // NULL for a NULL, which `try_validate_utf8` also returns for a string that is not valid.
    let value = input.arguments.clone().one()?;
    let valid = try_validate_utf8(input)?.is_not_null();
    Ok(when(value.is_not_null(), valid).end()?)
}

fn in_str_str_out_bool(
    func: impl Fn(expr::Expr, expr::Expr) -> expr::Expr,
) -> impl Fn(ScalarFunctionInput) -> PlanResult<expr::Expr> {
    move |input: ScalarFunctionInput| {
        let (arg1, arg2) = input
            .arguments
            .into_iter()
            .map(|expr| cast_to_logical_string_or_try(expr, input.function_context.schema, false))
            .collect::<PlanResult<Vec<_>>>()?
            .two()?;
        Ok(func(arg1, arg2))
    }
}

fn in_str_out_i32(
    func: impl Fn(expr::Expr) -> expr::Expr,
) -> impl Fn(ScalarFunctionInput) -> PlanResult<expr::Expr> {
    move |input: ScalarFunctionInput| Ok(cast(func(validate_utf8(input)?), DataType::Int32))
}

/// Dispatch for `to_char(expr, format)` and its alias `to_varchar`, following Spark's
/// `ToCharacterBuilder`: datetime input formats like `date_format`, binary input is
/// converted to a base64, hexadecimal, or UTF-8 string, and any other input is
/// formatted as a decimal value according to a number format.
fn to_char(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;
    let (value, format) = arguments
        .two()
        .map_err(|_| PlanError::invalid("to_char requires 2 arguments"))?;
    match value.get_type(function_context.schema)? {
        DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, _) => {
            let timezone = function_context.plan_config.session_timezone.clone();
            Ok(date_format(value, format, timezone.to_string()))
        }
        DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView
        | DataType::FixedSizeBinary(_) => {
            // Spark requires a foldable format for binary input since the format
            // determines the conversion function.
            let expr::Expr::Literal(scalar, _) = &format else {
                return Err(PlanError::invalid(
                    "to_char: the `format` parameter must be a string literal for binary input",
                ));
            };
            match scalar.try_as_str() {
                Some(Some(name)) => match name.trim().to_lowercase().as_str() {
                    "base64" => Ok(ScalarUDF::from(SparkBase64::new()).call(vec![value])),
                    "hex" => Ok(math_fn::hex(cast(value, DataType::Binary))),
                    "utf-8" => Ok(ScalarUDF::from(SparkDecode::new()).call(vec![value, format])),
                    invalid => Err(PlanError::invalid(format!(
                        "to_char: the value of the `format` parameter expects one of binary formats 'base64', 'hex', 'utf-8', but got '{invalid}'"
                    ))),
                },
                Some(None) => Err(PlanError::invalid(
                    "to_char: the `format` parameter expects a non-NULL value for binary input",
                )),
                None => Err(PlanError::invalid(
                    "to_char: the `format` parameter must be a string literal for binary input",
                )),
            }
        }
        _ => {
            require_constant("to_char", "format", Some(&format))?;
            let ansi_mode = function_context.plan_config.ansi_mode;
            Ok(ScalarUDF::from(SparkToChar::new(ansi_mode)).call(vec![value, format]))
        }
    }
}

pub(super) fn list_built_in_string_functions() -> Vec<(&'static str, ScalarFunction)> {
    use crate::function::common::ScalarFunctionBuilder as F;

    vec![
        ("ascii", F::custom(ascii)),
        ("base64", F::udf(SparkBase64::new())),
        ("bit_length", F::custom(bit_length)),
        ("btrim", F::custom(btrim)),
        ("char", F::udf(SparkChr::new())),
        ("char_length", F::custom(length)),
        ("character_length", F::custom(length)),
        ("chr", F::udf(SparkChr::new())),
        ("collate", F::custom(collate)),
        ("collation", F::custom(collation)),
        ("concat_ws", F::custom(concat_ws)),
        ("contains", F::custom(contains)),
        ("decode", F::custom(decode)),
        ("elt", F::custom(elt)),
        ("encode", F::udf(SparkEncode::new())),
        ("endswith", F::custom(endswith)),
        ("find_in_set", F::binary(expr_fn::find_in_set)),
        ("format_number", F::udf(FormatNumber::new())),
        ("format_string", F::udf(FormatStringFunc::new())),
        ("has_token", F::udf(HasToken::new())),
        ("has_token_prefix", F::udf(HasToken::prefix())),
        ("has_phrase", F::udf(HasToken::phrase())),
        (
            "initcap",
            F::custom(|input| {
                Ok(ScalarUDF::from(SparkInitcap::default()).call(vec![validate_utf8(input)?]))
            }),
        ),
        ("instr", F::binary(expr_fn::instr)),
        ("is_valid_utf8", F::custom(is_valid_utf8)),
        ("lcase", F::custom(lower)),
        ("left", F::custom(left)),
        ("len", F::custom(length)),
        ("length", F::custom(length)),
        ("levenshtein", F::udf(Levenshtein::new())),
        ("locate", F::custom(position)),
        ("lower", F::custom(lower)),
        ("lpad", F::custom(|input| pad(input, true))),
        ("ltrim", F::custom(trim_reversed(expr_fn::ltrim))),
        ("luhn_check", F::unary(string_fn::luhn_check)),
        ("make_valid_utf8", F::udf(MakeValidUtf8::new())),
        ("mask", F::udf(SparkMask::new())),
        ("octet_length", F::custom(octet_length)),
        ("overlay", F::udf(SparkOverlay::new())),
        ("position", F::custom(position)),
        ("printf", F::udf(FormatStringFunc::new())),
        ("quote", F::udf(SparkQuote::new())),
        ("randstr", F::udf(Randstr::new())),
        (
            "regexp_count",
            F::udf(SparkRegex::new(SparkRegexKind::Count)),
        ),
        ("regexp_extract", F::udf(SparkRegexpExtract::new())),
        ("regexp_extract_all", F::udf(SparkRegexpExtractAll::new())),
        ("regexp_instr", F::custom(regexp_instr)),
        ("regexp_replace", F::custom(regexp_replace)),
        (
            "regexp_substr",
            F::udf(SparkRegex::new(SparkRegexKind::Substr)),
        ),
        ("repeat", F::binary(expr_fn::repeat)),
        ("replace", F::var_arg(replace)),
        ("right", F::custom(right)),
        ("rpad", F::custom(|input| pad(input, false))),
        ("rtrim", F::custom(trim_reversed(expr_fn::rtrim))),
        ("sentences", F::udf(SparkSentences::new())),
        ("soundex", F::udf(Soundex::new())),
        ("space", F::unary(space)),
        ("split", F::udf(SparkSplit::new())),
        ("split_part", F::ternary(expr_fn::split_part)),
        ("startswith", F::custom(startswith)),
        ("substr", F::custom(substr)),
        ("substring", F::custom(substr)),
        ("substring_index", F::ternary(expr_fn::substr_index)),
        ("to_binary", F::udf(SparkToBinary::new())),
        ("to_char", F::custom(to_char)),
        ("to_number", F::udf(SparkToNumber::new(false))),
        ("to_varchar", F::custom(to_char)),
        ("translate", F::ternary(expr_fn::translate)),
        ("trim", F::custom(trim_reversed(expr_fn::trim))),
        ("try_to_binary", F::udf(SparkTryToBinary::new())),
        ("try_to_number", F::udf(SparkToNumber::new(true))),
        ("try_validate_utf8", F::custom(try_validate_utf8)),
        ("ucase", F::custom(upper)),
        ("unbase64", F::udf(SparkUnbase64::new())),
        ("upper", F::custom(upper)),
        ("validate_utf8", F::custom(validate_utf8)),
        ("strpos", F::binary(expr_fn::strpos)),
    ]
}

#[cfg(test)]
mod tests {
    use datafusion::prelude::SessionContext;
    use datafusion_common::DFSchema;

    use super::*;
    use crate::config::PlanConfig;
    use crate::function::common::FunctionContextInput;
    use crate::function::get_built_in_function;

    #[tokio::test]
    async fn spark_chr_and_regex_aliases_use_spark_semantics() -> PlanResult<()> {
        let context = SessionContext::new();
        let config = Arc::new(PlanConfig::default());
        let schema = Arc::new(DFSchema::empty());
        let cases = [
            (
                "chr",
                vec![lit(8232i32)],
                "spark_chr",
                ScalarValue::Utf8(Some("(".into())),
            ),
            (
                "char",
                vec![lit(8232i64)],
                "spark_chr",
                ScalarValue::Utf8(Some("(".into())),
            ),
            (
                "regexp_count",
                vec![lit("a\r"), lit("^a$")],
                "spark_regexp_count",
                ScalarValue::Int32(Some(1)),
            ),
            (
                "regexp_replace",
                vec![lit("a\r"), lit("^a$"), lit("x")],
                "spark_regexp_replace",
                ScalarValue::Utf8View(Some("x\r".into())),
            ),
            (
                "regexp_substr",
                vec![lit("a\r"), lit("^a$")],
                "spark_regexp_substr",
                ScalarValue::Utf8View(Some("a".into())),
            ),
            (
                "rlike",
                vec![lit("a\r"), lit("^a$")],
                "spark_rlike",
                ScalarValue::Boolean(Some(true)),
            ),
            (
                "regexp",
                vec![lit("a\r"), lit("^a$")],
                "spark_rlike",
                ScalarValue::Boolean(Some(true)),
            ),
            (
                "regexp_like",
                vec![lit("a\r"), lit("^a$")],
                "spark_rlike",
                ScalarValue::Boolean(Some(true)),
            ),
        ];
        let mut expressions = Vec::new();
        for (name, arguments, udf_name, _) in &cases {
            let expression = get_built_in_function(name)?(ScalarFunctionInput {
                arguments: arguments.clone(),
                function_context: FunctionContextInput {
                    argument_display_names: &[],
                    plan_config: &config,
                    session_context: &context,
                    schema: &schema,
                },
            })?;
            let expr::Expr::ScalarFunction(function) = &expression else {
                return Err(PlanError::internal(format!(
                    "expected a scalar UDF for {name}"
                )));
            };
            assert_eq!(function.func.name(), *udf_name, "{name}");
            if *udf_name == "spark_chr" {
                assert!(function.func.inner().is::<SparkChr>(), "{name}");
            } else {
                assert!(function.func.inner().is::<SparkRegex>(), "{name}");
            }
            expressions.push(expression.alias(*name));
        }
        let batches = context.read_empty()?.select(expressions)?.collect().await?;
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 1);
        for (index, (name, _, _, expected)) in cases.iter().enumerate() {
            assert_eq!(
                ScalarValue::try_from_array(batches[0].column(index), 0)?,
                *expected,
                "{name}"
            );
        }
        Ok(())
    }
}
