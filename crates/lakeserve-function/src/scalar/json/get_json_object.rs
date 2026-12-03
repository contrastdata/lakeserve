use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, StringBuilder};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::DataType;
use datafusion_common::cast::as_string_array;
use datafusion_common::{Result, ScalarValue, exec_err};
use datafusion_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility};
use jiter::{Jiter, JiterError, JiterErrorType, JsonErrorType, Peek};
use lakeserve_common_datafusion::display::spark_f64_to_string;

/// Spark's `get_json_object(json, path)` with the full JSONPath subset Spark accepts, including
/// the `[*]` array wildcard. Follows `GetJsonObjectEvaluator`: a single match is returned
/// as is (strings without quotes), several wildcard matches are returned as a JSON array,
/// and no match, an invalid path or malformed JSON gives NULL.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkGetJsonObject {
    signature: Signature,
}

impl Default for SparkGetJsonObject {
    fn default() -> Self {
        Self::new()
    }
}

impl SparkGetJsonObject {
    pub fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for SparkGetJsonObject {
    fn name(&self) -> &str {
        "spark_get_json_object"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        if arg_types.len() != 2 {
            return exec_err!(
                "`get_json_object` expects 2 arguments, got {}",
                arg_types.len()
            );
        }
        Ok(vec![DataType::Utf8, DataType::Utf8])
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [json, path] = args.args.as_slice() else {
            return exec_err!("`get_json_object` expects 2 arguments");
        };
        if let (ColumnarValue::Scalar(json), ColumnarValue::Scalar(path)) = (json, path) {
            let json = utf8_scalar(json)?;
            let path = utf8_scalar(path)?.and_then(parse_path);
            let value = match (json, path) {
                (Some(json), Some(path)) => {
                    evaluate(json, &path, &mut Generator::default()).map(str::to_string)
                }
                _ => None,
            };
            return Ok(ColumnarValue::Scalar(ScalarValue::Utf8(value)));
        }
        let json = cast(&json.to_array(args.number_rows)?, &DataType::Utf8)?;
        let json = as_string_array(&json)?;
        let mut builder = StringBuilder::with_capacity(json.len(), 0);
        let mut g = Generator::default();
        match path {
            ColumnarValue::Scalar(path) => {
                let path = utf8_scalar(path)?.and_then(parse_path);
                for json in json.iter() {
                    builder.append_option(
                        json.zip(path.as_ref())
                            .and_then(|(j, p)| evaluate(j, p, &mut g)),
                    );
                }
            }
            ColumnarValue::Array(path) => {
                let path = cast(path, &DataType::Utf8)?;
                let path = as_string_array(&path)?;
                for (json, path) in json.iter().zip(path.iter()) {
                    let value = json
                        .zip(path.and_then(parse_path))
                        .and_then(|(j, p)| evaluate(j, &p, &mut g));
                    builder.append_option(value);
                }
            }
        }
        Ok(ColumnarValue::Array(Arc::new(builder.finish()) as ArrayRef))
    }
}

fn utf8_scalar(value: &ScalarValue) -> Result<Option<&str>> {
    match value {
        ScalarValue::Utf8(v) | ScalarValue::LargeUtf8(v) | ScalarValue::Utf8View(v) => {
            Ok(v.as_deref())
        }
        ScalarValue::Null => Ok(None),
        other => exec_err!("`get_json_object` expects string arguments, got {other}"),
    }
}

/// Spark's `PathInstruction`.
#[derive(Debug, Clone, PartialEq)]
enum Instruction {
    Subscript,
    Wildcard,
    Key,
    Index(u64),
    Named(String),
}

/// Spark's `JsonPathParser`: `$` followed by `.name`, `['name']`, `.*`, `['*']`, `[*]` or
/// `[n]`. Like Scala's `RegexParsers`, whitespace before each token and at the end is skipped.
fn parse_path(path: &str) -> Option<Vec<Instruction>> {
    let mut rest = skip_whitespace(path).strip_prefix('$')?;
    let mut instructions = vec![];
    loop {
        rest = skip_whitespace(rest);
        if rest.is_empty() {
            return Some(instructions);
        }
        if let Some(r) = rest
            .strip_prefix(".*")
            .or_else(|| rest.strip_prefix("['*']"))
        {
            instructions.push(Instruction::Wildcard);
            rest = r;
        } else if let Some(r) = rest.strip_prefix('.') {
            let r = skip_whitespace(r);
            let end = r.find(['.', '[']).unwrap_or(r.len());
            if end == 0 {
                return None;
            }
            instructions.extend([Instruction::Key, Instruction::Named(r[..end].to_string())]);
            rest = &r[end..];
        } else if let Some(r) = rest.strip_prefix("['") {
            let r = skip_whitespace(r);
            let end = r.find('\'').unwrap_or(r.len());
            if end == 0 {
                return None;
            }
            let name = r[..end].to_string();
            rest = r[end..].strip_prefix("']")?;
            instructions.extend([Instruction::Key, Instruction::Named(name)]);
        } else {
            let r = skip_whitespace(rest.strip_prefix('[')?);
            let (operand, r) = if let Some(r) = r.strip_prefix('*') {
                (Instruction::Wildcard, r)
            } else {
                let end = r.find(|c: char| !c.is_ascii_digit()).unwrap_or(r.len());
                if end == 0 {
                    return None;
                }
                (Instruction::Index(r[..end].parse().ok()?), &r[end..])
            };
            rest = skip_whitespace(r).strip_prefix(']')?;
            instructions.extend([Instruction::Subscript, operand]);
        }
    }
}

/// Java's `\s`: space, tab, line feed, vertical tab, form feed and carriage return.
fn skip_whitespace(s: &str) -> &str {
    s.trim_start_matches([' ', '\t', '\n', '\u{0B}', '\u{0C}', '\r'])
}

/// Evaluates `path` on the first JSON value of `json` into `g`, like Spark reading the document
/// with Jackson's streaming parser: anything after the first value is ignored, and a malformed
/// value gives no result.
fn evaluate<'g>(json: &str, path: &[Instruction], g: &'g mut Generator) -> Option<&'g str> {
    let walk = |g: &mut Generator, skip: Skip| -> Walk<bool> {
        g.clear();
        let mut jiter = Jiter::new(json.as_bytes());
        let peek = jiter.peek()?;
        evaluate_path(&mut jiter, peek, 0, g, Style::Raw, path, skip)
    };
    let matched = match walk(g, Skip::Fast) {
        // A value off the path nests deeper than jiter's own skip goes: skip it by hand.
        Err(Invalid::TooDeepToSkip) => walk(g, Skip::Exact),
        walked => walked,
    };
    matched.ok()?.then_some(g.out.as_str())
}

/// Jackson's default limit of nested arrays and objects; a deeper document is not read.
const MAX_DEPTH: usize = 1000;

/// The nesting below a value that jiter's own skip reads: it fails on a deeper value.
const JITER_SKIP_DEPTH: usize = 200;

enum Invalid {
    /// The document is malformed, or nests deeper than [`MAX_DEPTH`].
    Malformed,
    /// jiter's skip of a value off the path stopped at its own nesting limit.
    TooDeepToSkip,
}

impl From<JiterError> for Invalid {
    fn from(error: JiterError) -> Self {
        match error.error_type {
            JiterErrorType::JsonError(JsonErrorType::RecursionLimitExceeded) => {
                Invalid::TooDeepToSkip
            }
            _ => Invalid::Malformed,
        }
    }
}

/// How values off the path are skipped.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Skip {
    /// By jiter, which checks them without decoding, where its nesting limit is within Jackson's.
    Fast,
    /// Value by value, to Jackson's nesting limit.
    Exact,
}

type Walk<T> = std::result::Result<T, Invalid>;

/// The nesting of the values inside an array or object at nesting `depth`.
fn enter(depth: usize) -> Walk<usize> {
    if depth < MAX_DEPTH {
        Ok(depth + 1)
    } else {
        Err(Invalid::Malformed)
    }
}

/// Reads the items of the array at nesting `depth`, whose start has been peeked.
fn for_each_item<'j>(
    jiter: &mut Jiter<'j>,
    depth: usize,
    mut f: impl FnMut(&mut Jiter<'j>, Peek, usize) -> Walk<()>,
) -> Walk<()> {
    let depth = enter(depth)?;
    let mut next = jiter.known_array()?;
    while let Some(peek) = next {
        f(jiter, peek, depth)?;
        next = jiter.array_step()?;
    }
    Ok(())
}

/// Whether an object key, as written in the document, is `name`; only a key with escapes is
/// decoded.
fn key_is(raw: &[u8], name: &str) -> bool {
    if !raw.contains(&b'\\') {
        return raw == name.as_bytes();
    }
    let mut quoted = Vec::with_capacity(raw.len() + 2);
    quoted.push(b'"');
    quoted.extend_from_slice(raw);
    quoted.push(b'"');
    Jiter::new(&quoted).next_str().is_ok_and(|key| key == name)
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Style {
    Raw,
    Quoted,
    Flatten,
}

/// Spark's `evaluatePath` on the value at `peek`, returning whether anything matched. Like
/// Spark, it reads the whole value: fields after a match and values off the path are skipped.
#[recursive::recursive]
fn evaluate_path(
    jiter: &mut Jiter<'_>,
    peek: Peek,
    depth: usize,
    g: &mut Generator,
    style: Style,
    path: &[Instruction],
    skip_mode: Skip,
) -> Walk<bool> {
    use Instruction::*;
    match (peek, path) {
        (Peek::String, []) if style == Style::Raw => {
            g.out.push_str(jiter.known_str()?);
            Ok(true)
        }
        (Peek::Array, []) if style == Style::Flatten => {
            let mut dirty = false;
            for_each_item(jiter, depth, |jiter, peek, depth| {
                dirty |= evaluate_path(jiter, peek, depth, g, style, &[], skip_mode)?;
                Ok(())
            })?;
            Ok(dirty)
        }
        (_, []) => {
            g.before_value();
            copy(jiter, peek, depth, &mut g.out)?;
            Ok(true)
        }
        (Peek::Object, [Key, xs @ ..]) => {
            let depth = enter(depth)?;
            let mut dirty = false;
            let mut key = jiter.next_object_bytes()?;
            while let Some(raw) = key {
                // The path that the field's value follows, and whether a null value is no match.
                let target = match xs {
                    _ if dirty => None,
                    [Named(n), rest @ ..] if key_is(raw, n) => Some((rest, true)),
                    [Wildcard, rest @ ..] => Some((rest, false)),
                    _ => None,
                };
                let peek = jiter.peek()?;
                match target {
                    // A later field of the same name may still match.
                    Some((_, true)) if peek == Peek::Null => jiter.known_null()?,
                    Some((rest, _)) => {
                        dirty = evaluate_path(jiter, peek, depth, g, style, rest, skip_mode)?;
                    }
                    None => skip(jiter, peek, depth, skip_mode)?,
                }
                key = jiter.next_key_bytes()?;
            }
            Ok(dirty)
        }
        (Peek::Array, [Subscript, Wildcard, Subscript, Wildcard, xs @ ..]) => {
            // Hive's double wildcard flattens the inner arrays.
            g.start_array();
            let mut dirty = false;
            for_each_item(jiter, depth, |jiter, peek, depth| {
                dirty |= evaluate_path(jiter, peek, depth, g, Style::Flatten, xs, skip_mode)?;
                Ok(())
            })?;
            g.end_array();
            Ok(dirty)
        }
        (Peek::Array, [Subscript, Wildcard, xs @ ..]) if style != Style::Quoted => {
            let next_style = match style {
                Style::Flatten => Style::Flatten,
                _ => Style::Quoted,
            };
            let mut buffer = Generator::default();
            buffer.start_array();
            let mut matches = 0;
            for_each_item(jiter, depth, |jiter, peek, depth| {
                matches += usize::from(evaluate_path(
                    jiter,
                    peek,
                    depth,
                    &mut buffer,
                    next_style,
                    xs,
                    skip_mode,
                )?);
                Ok(())
            })?;
            buffer.end_array();
            // A single match is written without the enclosing array.
            match matches {
                0 => {}
                1 => g.write_raw_value(&buffer.out[1..buffer.out.len() - 1]),
                _ => g.write_raw_value(&buffer.out),
            }
            Ok(matches > 0)
        }
        (Peek::Array, [Subscript, Wildcard, xs @ ..]) => {
            g.start_array();
            let mut dirty = false;
            for_each_item(jiter, depth, |jiter, peek, depth| {
                dirty |= evaluate_path(jiter, peek, depth, g, Style::Quoted, xs, skip_mode)?;
                Ok(())
            })?;
            g.end_array();
            Ok(dirty)
        }
        (Peek::Array, [Subscript, Index(i), xs @ ..]) => {
            let style = match xs {
                [Subscript, Wildcard, ..] => Style::Quoted,
                _ => style,
            };
            let (mut dirty, mut index) = (false, 0);
            for_each_item(jiter, depth, |jiter, peek, depth| {
                if index == *i {
                    dirty = evaluate_path(jiter, peek, depth, g, style, xs, skip_mode)?;
                } else {
                    skip(jiter, peek, depth, skip_mode)?;
                }
                index += 1;
                Ok(())
            })?;
            Ok(dirty)
        }
        _ => {
            skip(jiter, peek, depth, skip_mode)?;
            Ok(false)
        }
    }
}

/// Writes the value at `peek` as Jackson's `copyCurrentStructure` does: compact, an integer
/// with its digits, as Jackson keeps it as a long or a `BigInteger`, and a fraction or exponent
/// as a Java double.
fn copy(jiter: &mut Jiter<'_>, peek: Peek, depth: usize, out: &mut String) -> Walk<()> {
    match peek {
        Peek::Array | Peek::Object => copy_container(jiter, peek, depth, out),
        Peek::Null => {
            jiter.known_null()?;
            out.push_str("null");
            Ok(())
        }
        Peek::True | Peek::False => {
            out.push_str(if jiter.known_bool(peek)? {
                "true"
            } else {
                "false"
            });
            Ok(())
        }
        Peek::String => {
            write_string(out, jiter.known_str()?);
            Ok(())
        }
        _ => write_number(out, jiter.known_number_bytes(peek)?),
    }
}

/// [`copy`] of an array or object.
#[recursive::recursive]
fn copy_container(jiter: &mut Jiter<'_>, peek: Peek, depth: usize, out: &mut String) -> Walk<()> {
    if peek == Peek::Array {
        out.push('[');
        let mut first = true;
        for_each_item(jiter, depth, |jiter, peek, depth| {
            if !std::mem::take(&mut first) {
                out.push(',');
            }
            copy(jiter, peek, depth, out)
        })?;
        out.push(']');
        return Ok(());
    }
    let depth = enter(depth)?;
    out.push('{');
    let mut key = jiter.known_object()?;
    let mut first = true;
    while let Some(name) = key {
        if !std::mem::take(&mut first) {
            out.push(',');
        }
        write_string(out, name);
        out.push(':');
        let peek = jiter.peek()?;
        copy(jiter, peek, depth, out)?;
        key = jiter.next_key()?;
    }
    out.push('}');
    Ok(())
}

fn write_number(out: &mut String, number: &[u8]) -> Walk<()> {
    let number = std::str::from_utf8(number).map_err(|_| Invalid::Malformed)?;
    if number.contains(['.', 'e', 'E']) {
        let float: f64 = number.parse().map_err(|_| Invalid::Malformed)?;
        let text = spark_f64_to_string(float);
        // Jackson quotes the doubles that are not numbers in JSON.
        if float.is_finite() {
            out.push_str(&text);
        } else {
            write_string(out, &text);
        }
    } else if number == "-0" {
        out.push('0');
    } else {
        out.push_str(number);
    }
    Ok(())
}

/// Reads past the value at `peek`, which must still be well formed, as Jackson's `skipChildren`.
fn skip(jiter: &mut Jiter<'_>, peek: Peek, depth: usize, mode: Skip) -> Walk<()> {
    let container = matches!(peek, Peek::Array | Peek::Object);
    // jiter's skip reads any scalar, and a container whose nesting its limit keeps within
    // Jackson's; past its limit it fails, and the document is read again with exact skips.
    if !container || (mode == Skip::Fast && depth + JITER_SKIP_DEPTH <= MAX_DEPTH) {
        return Ok(jiter.known_skip(peek)?);
    }
    skip_container(jiter, peek, depth, mode)
}

/// [`skip`] of an array or object, value by value.
#[recursive::recursive]
fn skip_container(jiter: &mut Jiter<'_>, peek: Peek, depth: usize, mode: Skip) -> Walk<()> {
    if peek == Peek::Array {
        return for_each_item(jiter, depth, |jiter, peek, depth| {
            skip(jiter, peek, depth, mode)
        });
    }
    let depth = enter(depth)?;
    let mut more = jiter.next_object_bytes()?.is_some();
    while more {
        let peek = jiter.peek()?;
        skip(jiter, peek, depth, mode)?;
        more = jiter.next_key_bytes()?.is_some();
    }
    Ok(())
}

/// A compact JSON writer that places separators like Jackson's `JsonGenerator`.
#[derive(Default)]
struct Generator {
    out: String,
    /// Whether each open array has a value yet.
    arrays: Vec<bool>,
    has_root_value: bool,
}

impl Generator {
    fn clear(&mut self) {
        self.out.clear();
        self.arrays.clear();
        self.has_root_value = false;
    }

    fn before_value(&mut self) {
        match self.arrays.last_mut() {
            Some(has_value) => {
                if *has_value {
                    self.out.push(',');
                }
                *has_value = true;
            }
            None => {
                if self.has_root_value {
                    self.out.push(' ');
                }
                self.has_root_value = true;
            }
        }
    }

    fn start_array(&mut self) {
        self.before_value();
        self.out.push('[');
        self.arrays.push(false);
    }

    fn end_array(&mut self) {
        self.arrays.pop();
        self.out.push(']');
    }

    fn write_raw_value(&mut self, raw: &str) {
        self.before_value();
        self.out.push_str(raw);
    }
}

/// Jackson's string escaping: quotes, backslashes and control characters.
fn write_string(out: &mut String, s: &str) {
    out.push('"');
    if !s.bytes().any(|b| b == b'"' || b == b'\\' || b < 0x20) {
        out.push_str(s);
        out.push('"');
        return;
    }
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{08}' => out.push_str("\\b"),
            '\u{0C}' => out.push_str("\\f"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04X}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
}

#[cfg(test)]
mod tests {
    use super::*;

    fn get(json: &str, path: &str) -> Option<String> {
        evaluate(json, &parse_path(path)?, &mut Generator::default()).map(str::to_string)
    }

    #[test]
    fn test_nesting_past_jacksons_limit_is_not_read() -> std::io::Result<()> {
        let nested = |depth: usize| format!("{}1{}", "[".repeat(depth), "]".repeat(depth));
        // On a stack far smaller than a query worker's, the readers grow it as needed.
        let empty = |depth: usize| format!("{}{}", "[".repeat(depth), "]".repeat(depth));
        let results = std::thread::Builder::new()
            .stack_size(256 * 1024)
            .spawn(move || {
                [
                    get(&nested(MAX_DEPTH), "$"),
                    get(&nested(MAX_DEPTH + 1), "$"),
                    get(&empty(MAX_DEPTH), "$").map(|s| s.len().to_string()),
                    get(&empty(MAX_DEPTH + 1), "$"),
                    // Values off the path are read to the same limit, past jiter's own.
                    get(
                        &format!(r#"{{"a":1,"b":{}}}"#, nested(JITER_SKIP_DEPTH + 50)),
                        "$.a",
                    ),
                    get(
                        &format!(r#"{{"a":1,"b":{}}}"#, nested(MAX_DEPTH - 1)),
                        "$.a",
                    ),
                    get(&format!(r#"{{"a":1,"b":{}}}"#, nested(MAX_DEPTH)), "$.a"),
                ]
            })?
            .join()
            .map_err(|_| std::io::Error::other("the reader panicked"))?;
        let expected = [
            Some(nested(MAX_DEPTH)),
            None,
            Some((2 * MAX_DEPTH).to_string()),
            None,
            Some("1".to_string()),
            Some("1".to_string()),
            None,
        ];
        assert_eq!(results, expected);
        Ok(())
    }

    #[test]
    fn test_wildcards() {
        let cases = [
            (r#"[{"a":"b"},{"a":"c"}]"#, "$[*].a", Some(r#"["b","c"]"#)),
            (r#"[{"a":"b"}]"#, "$[*].a", Some(r#""b""#)),
            (r#"{"x":[1,2,3]}"#, "$.x[*]", Some("[1,2,3]")),
            ("[1,[2,3]]", "$[*]", Some("[1,[2,3]]")),
            (r#"{"a":[{"b":1},{"b":2}]}"#, "$.a[*].b", Some("[1,2]")),
            ("[]", "$[*]", None),
            (r#"[{"a":1},{"b":2}]"#, "$[*].a", Some("1")),
            ("[[1,2],[3]]", "$[*][*]", Some("[1,2,3]")),
            (r#"[{"a":[1,2]},{"a":[3]}]"#, "$[*].a", Some("[[1,2],[3]]")),
            (r#"{"a":"x"}"#, "$.a", Some("x")),
            (r#"{"a":null}"#, "$.a", None),
            (r#"{"a":[1.50,2e3]}"#, "$.a[0]", Some("1.5")),
            (r#"{"a":[1.50,2e3]}"#, "$.a[*]", Some("[1.5,2000.0]")),
            (r#"{"a":"x"} trailing"#, "$.a", Some("x")),
            (
                r#"{"a":[1.50,2e3,1e20,-0]}"#,
                "$.a[*]",
                Some("[1.5,2000.0,1.0E20,0]"),
            ),
            (r#"{"a":[-0.0,-0]}"#, "$.a", Some("[-0.0,0]")),
            (
                r#"{"a":[1e400,-1e400]}"#,
                "$.a",
                Some(r#"["Infinity","-Infinity"]"#),
            ),
            (r#"{"a":1e400}"#, "$.a", Some(r#""Infinity""#)),
            (r#"{"a":1,"a":2}"#, "$.a", Some("1")),
            (r#"{"a":null,"a":2}"#, "$.a", Some("2")),
            (r#"{"\u0061":1}"#, "$.a", Some("1")),
            (
                r#"{"x\"y":1,"b":{"\u0063":[1]}}"#,
                "$.b",
                Some(r#"{"c":[1]}"#),
            ),
            (r#"{"a":1,"a":{"b":2}}"#, "$.a.b", Some("2")),
            (r#"{"a":1,"b":[1,}"#, "$.a", None),
            (r#"{"a":[1,2,3]} {"#, "$.a[2]", Some("3")),
            (r#"{"a":1.50}"#, "$.a", Some("1.5")),
            (
                r#"{"a":{"b" : 1e2, "c":"x"}}"#,
                "$.a",
                Some(r#"{"b":100.0,"c":"x"}"#),
            ),
            (
                r#"{"a":12345678901234567890}"#,
                "$.a",
                Some("12345678901234567890"),
            ),
            (r#"{"a":"\u0041"}"#, "$.a", Some("A")),
            (
                r#"{"a":-12345678901234567890123}"#,
                "$.a",
                Some("-12345678901234567890123"),
            ),
            ("[1", "$[0]", None),
        ];
        for (json, path, expected) in cases {
            assert_eq!(get(json, path).as_deref(), expected, "{json} {path}");
        }
    }

    #[test]
    fn test_parse_path() {
        use Instruction::*;
        assert_eq!(
            parse_path("$.a['b.c'][*][2]"),
            Some(vec![
                Key,
                Named("a".to_string()),
                Key,
                Named("b.c".to_string()),
                Subscript,
                Wildcard,
                Subscript,
                Index(2),
            ])
        );
        assert_eq!(parse_path("$.*"), Some(vec![Wildcard]));
        assert_eq!(parse_path("a"), None);
        assert_eq!(parse_path("$["), None);
        assert_eq!(parse_path("$.*a"), None);
    }
}
