mod token;

use std::cell::RefCell;
use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, BooleanBuilder, ByteView, Int32Builder, MAX_INLINE_VIEW_LEN, StringViewArray,
    StringViewBuilder, UInt32Array,
};
use datafusion::arrow::compute::{cast, interleave, take};
use datafusion::arrow::datatypes::DataType;
use datafusion::physical_expr_common::distinct_views::evaluate_distinct;
use datafusion_common::cast::{as_int32_array, as_string_view_array};
use datafusion_common::types::{logical_int32, logical_string};
use datafusion_common::{Result, ScalarValue, exec_datafusion_err, exec_err};
use datafusion_expr::function::Hint;
use datafusion_expr::{
    Coercion, ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, TypeSignature,
    TypeSignatureClass, Volatility,
};
use datafusion_functions::regex::regexpreplace::RegexpReplaceFunc;
use fancy_regex::{Captures, Regex};
use regex_syntax::hir::Look;
pub use token::TokenPattern;

use crate::functions_utils::{StrMemo, make_scalar_function};
use crate::scalar::string::java_regex;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SparkRegexKind {
    Replace,
    Count,
    Substr,
    Like,
    Instr,
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkRegex {
    kind: SparkRegexKind,
    signature: Signature,
}

impl SparkRegexKind {
    fn result_type(self) -> DataType {
        match self {
            SparkRegexKind::Replace | SparkRegexKind::Substr => DataType::Utf8View,
            SparkRegexKind::Count | SparkRegexKind::Instr => DataType::Int32,
            SparkRegexKind::Like => DataType::Boolean,
        }
    }
}

impl SparkRegex {
    pub fn new(kind: SparkRegexKind) -> Self {
        Self {
            kind,
            signature: match kind {
                SparkRegexKind::Replace => Signature::one_of(
                    vec![
                        TypeSignature::String(3),
                        // From a position, which counts UTF-16 code units from 1.
                        TypeSignature::Coercible(vec![
                            Coercion::new_exact(TypeSignatureClass::Native(logical_string())),
                            Coercion::new_exact(TypeSignatureClass::Native(logical_string())),
                            Coercion::new_exact(TypeSignatureClass::Native(logical_string())),
                            Coercion::new_exact(TypeSignatureClass::Native(logical_int32())),
                        ]),
                    ],
                    Volatility::Immutable,
                ),
                _ => Signature::string(2, Volatility::Immutable),
            },
        }
    }

    pub fn kind(&self) -> SparkRegexKind {
        self.kind
    }
}

impl ScalarUDFImpl for SparkRegex {
    fn name(&self) -> &str {
        match self.kind {
            SparkRegexKind::Replace => "spark_regexp_replace",
            SparkRegexKind::Count => "spark_regexp_count",
            SparkRegexKind::Substr => "spark_regexp_substr",
            SparkRegexKind::Like => "spark_rlike",
            SparkRegexKind::Instr => "spark_regexp_search_position",
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(self.kind.result_type())
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        // Rows that share a string share its result, unless the pattern differs between them.
        if let Some((ColumnarValue::Array(values), rest)) = args.args.split_first()
            && rest
                .iter()
                .all(|arg| matches!(arg, ColumnarValue::Scalar(_)))
        {
            let repeated = evaluate_distinct(values, |distinct| {
                let rows = distinct.len();
                let mut args = args.clone();
                args.args[0] = ColumnarValue::Array(distinct);
                args.number_rows = rows;
                self.invoke_rows(args)?.into_array(rows)
            })?;
            if let Some(repeated) = repeated {
                return Ok(ColumnarValue::Array(repeated));
            }
        }
        self.invoke_rows(args)
    }
}

impl SparkRegex {
    /// Evaluates every row.
    fn invoke_rows(&self, mut args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let has_position = self.kind == SparkRegexKind::Replace && args.args.len() == 4;
        let expected = if self.kind == SparkRegexKind::Replace {
            3
        } else {
            2
        };
        if args.args.len() != expected && !has_position {
            return exec_err!("{} requires {expected} arguments", self.name());
        }
        let kind = self.kind;
        let fallback = make_scalar_function(
            move |args| evaluate(kind, args),
            vec![Hint::Pad, Hint::AcceptsSingular, Hint::AcceptsSingular],
        );
        if has_position {
            args.args[3] = ColumnarValue::Array(args.args[3].to_array(args.number_rows)?);
            return fallback(&args.args);
        }
        if kind != SparkRegexKind::Replace {
            return fallback(&args.args);
        }
        let Some(extract) = extraction(&args.args)? else {
            return fallback(&args.args);
        };
        let terminated = match &args.args[0] {
            _ if matches!(extract, Extraction::Exact(_)) => None,
            ColumnarValue::Scalar(s) if s.try_as_str().flatten().is_some_and(has_terminator) => {
                return fallback(&args.args);
            }
            ColumnarValue::Scalar(_) => None,
            ColumnarValue::Array(a) => {
                let values = cast(a, &DataType::Utf8View)?;
                let rows = terminated_rows(as_string_view_array(&values)?);
                (!rows.is_empty()).then_some((values, rows))
            }
        };
        let slow = terminated
            .map(|(values, rows)| {
                let values = take(&values, &UInt32Array::from(rows.clone()), None)?;
                let mut slow_args = args.args.clone();
                slow_args[0] = ColumnarValue::Array(values);
                Ok::<_, datafusion_common::DataFusionError>((
                    fallback(&slow_args)?.into_array(rows.len())?,
                    rows,
                ))
            })
            .transpose()?;
        let string_type = args.args[0].data_type();
        let scalar = |s| {
            ColumnarValue::Scalar(match string_type {
                DataType::LargeUtf8 => ScalarValue::LargeUtf8(Some(s)),
                DataType::Utf8View => ScalarValue::Utf8View(Some(s)),
                _ => ScalarValue::Utf8(Some(s)),
            })
        };
        if let Extraction::Exact(pattern) | Extraction::Guarded(pattern) = extract {
            args.args[1] = scalar(pattern);
        }
        args.args[2] = scalar("${1}".to_owned());
        let fast = match RegexpReplaceFunc::new().invoke_with_args(args)? {
            ColumnarValue::Array(array) => cast(&array, &DataType::Utf8View)?,
            ColumnarValue::Scalar(value) => {
                return Ok(ColumnarValue::Scalar(value.cast_to(&DataType::Utf8View)?));
            }
        };
        let Some((slow, rows)) = slow else {
            return Ok(ColumnarValue::Array(fast));
        };
        let mut rows = rows.into_iter().enumerate().peekable();
        let indices = (0..fast.len())
            .map(|i| match rows.next_if(|&(_, row)| row as usize == i) {
                Some((k, _)) => (1, k),
                None => (0, i),
            })
            .collect::<Vec<_>>();
        Ok(ColumnarValue::Array(interleave(
            &[fast.as_ref(), slow.as_ref()],
            &indices,
        )?))
    }
}

/// Java's `.` and `$` treat `\r`, `\u{85}`, `\u{2028}` and `\u{2029}` as line terminators
/// besides `\n`, so only values without them may take the Rust regex extraction path.
fn has_terminator(s: &str) -> bool {
    let bytes = s.as_bytes();
    memchr::memchr2(b'\n', b'\r', bytes).is_some()
        || memchr::memchr2_iter(0xc2, 0xe2, bytes).any(|i| {
            matches!(
                &bytes[i..],
                [0xc2, 0x85, ..] | [0xe2, 0x80, 0xa8 | 0xa9, ..]
            )
        })
}

/// All Java line terminators either fit in one ASCII byte or start with
/// one of these two UTF-8 lead bytes. Let the exact check handle decoys.
fn possible_terminator(bytes: &[u8]) -> bool {
    memchr::memchr2(b'\n', b'\r', bytes).is_some() || memchr::memchr2(0xc2, 0xe2, bytes).is_some()
}

/// As in Arrow's adjacent substring search, amortize search setup over
/// nearby values, and back off on layouts such as dictionary gathers.
fn terminated_rows(values: &StringViewArray) -> Vec<u32> {
    const CHUNK: usize = 64;
    // There is no shared storage to search in an all-inline array.
    if values.data_buffers().is_empty() {
        return values
            .iter()
            .enumerate()
            .filter(|(_, s)| s.is_some_and(has_terminator))
            .map(|(i, _)| i as u32)
            .collect();
    }

    let mut rows = Vec::new();
    // Occasional gaps should only cost one chunk. Repeated failures
    // (scattered views or many line breaks) back off to one probe in 16.
    let mut retry = 0;
    let mut delay = 1;
    for (i, views) in values.views().chunks(CHUNK).enumerate() {
        if i >= retry {
            if no_terminators(values, views) {
                delay = 1;
                continue;
            }
            retry = i + delay;
            delay = (delay * 2).min(16);
        }
        let start = i * CHUNK;
        for row in start..start + views.len() {
            if values.is_valid(row) && has_terminator(values.value(row)) {
                rows.push(row as u32);
            }
        }
    }
    rows
}

/// Only a negative result is conclusive. A hit can be in a gap between
/// views, including a Parquet length prefix. In that case, or if the views
/// aren't adjacent, the caller checks each string separately.
fn no_terminators(values: &StringViewArray, views: &[u128]) -> bool {
    // Allow small gaps for length prefixes, inline strings and filtered rows.
    const MAX_GAP: usize = 32;
    let mut buffer = 0;
    let mut start = 0;
    let mut end = 0;
    for &raw in views {
        let len = raw as u32;
        if len <= MAX_INLINE_VIEW_LEN {
            // Inline strings aren't in the backing buffer. Empty views
            // (including the usual null representation) need no check.
            if len != 0 && possible_terminator(&raw.to_le_bytes()[4..4 + len as usize]) {
                return false;
            }
            continue;
        }

        let view = ByteView::from(raw);
        let offset = view.offset as usize;
        if end == 0 {
            buffer = view.buffer_index;
            start = offset;
        } else if view.buffer_index != buffer || offset < end || offset - end > MAX_GAP {
            return false;
        }
        let Some(next) = offset.checked_add(len as usize) else {
            return false;
        };
        end = next;
    }
    // Bound the second scan on a hit. For wide strings the cost of
    // starting an individual search is small compared to the scan itself.
    if end - start > 32 * 1024 {
        return false;
    }
    // A null slot can contain arbitrary bits. Only search a valid span.
    end == 0
        || values
            .data_buffers()
            .get(buffer as usize)
            .and_then(|b| b.get(start..end))
            .is_some_and(|bytes| !possible_terminator(bytes))
}

#[derive(Clone)]
enum Extraction {
    /// The original pattern already ends in `.*$`.
    Original,
    /// Equivalent on inputs with no Java line terminators.
    Guarded(String),
    /// Equivalent on every input, including embedded and final newlines.
    Exact(String),
}

fn extraction(args: &[ColumnarValue]) -> Result<Option<Extraction>> {
    let (ColumnarValue::Scalar(pattern), ColumnarValue::Scalar(replacement)) = (&args[1], &args[2])
    else {
        return Ok(None);
    };
    let (Some(Some(pattern)), Some(Some("$1"))) = (pattern.try_as_str(), replacement.try_as_str())
    else {
        return Ok(None);
    };
    if !pattern.ends_with(".*$") && !pattern.ends_with(r"\z") {
        return Ok(None);
    }

    // Both matchers reuse compiled patterns across batches. The check that
    // lets us use the faster one also parses the pattern, and depends only on
    // its text once the replacement is known to be $1. Check each batch for
    // line terminators as usual.
    const RECENT_PATTERNS: usize = 8;
    const MAX_BYTES: usize = 4096;
    thread_local! {
        static RECENT: RefCell<Vec<(String, Extraction)>> = const { RefCell::new(Vec::new()) };
    }
    if pattern.len() > MAX_BYTES {
        return check_extraction(pattern);
    }
    if let Some(hit) = RECENT.with_borrow(|recent| {
        recent
            .iter()
            .rev()
            .find(|(key, _)| key == pattern)
            .map(|(_, value)| value.clone())
    }) {
        return Ok(Some(hit));
    }
    let Some(extract) = check_extraction(pattern)? else {
        return Ok(None);
    };
    // A translated pattern can be much longer than the original.
    let len = match &extract {
        Extraction::Original => 0,
        Extraction::Exact(p) | Extraction::Guarded(p) => p.len(),
    };
    if len <= MAX_BYTES {
        RECENT.with_borrow_mut(|recent| {
            if recent.len() == RECENT_PATTERNS {
                recent.remove(0);
            }
            recent.push((pattern.to_owned(), extract.clone()));
        });
    }
    Ok(Some(extract))
}

fn check_extraction(pattern: &str) -> Result<Option<Extraction>> {
    if pattern.ends_with(r"\z") {
        return Ok(absolute_extract(pattern));
    }
    let Some(short) = pattern.strip_suffix(".*$") else {
        return Ok(None);
    };
    if !single_capture(short) {
        return Ok(None);
    }
    java_regex::translate(pattern)?;
    Ok(Some(Extraction::Original))
}

fn single_capture(short: &str) -> bool {
    short.starts_with('^')
        && regex_syntax::parse(short).is_ok_and(|p| {
            p.properties().look_set_prefix().contains(Look::Start)
                && p.properties().explicit_captures_len() == 1
        })
}

/// DataFusion extracts a single capture from `^prefix.*$`. With an absolute
/// end anchor, any trailing class that accepts every non-line-terminator
/// can stand in for the dot on the same rows. Keep the original expression
/// for the rows with line terminators.
fn absolute_extract(pattern: &str) -> Option<Extraction> {
    use fancy_regex::{Assertion, Expr};
    use regex_syntax::hir::{Class, HirKind};

    // Use the Java front end first. In particular, possessive repeats and
    // lookarounds do not have Rust regex semantics. Invalid patterns still
    // go through the usual lazy error path.
    let regex = java_regex::compile(pattern).ok()?;
    let Expr::Concat(mut parts) = Expr::parse_tree(regex.as_str()).ok()?.expr else {
        return None;
    };
    let Expr::Assertion(Assertion::EndText) = parts.pop()? else {
        return None;
    };
    let Expr::Repeat {
        child,
        lo: 0,
        hi: usize::MAX,
        ..
    } = parts.pop()?
    else {
        return None;
    };
    // Rust's dot excludes only LF. Every other class needs the Java
    // terminator check before using the shortened match.
    let exact = match *child {
        Expr::Any { .. } => false,
        Expr::Delegate { inner, .. } => {
            let HirKind::Class(Class::Unicode(mut class)) =
                regex_syntax::parse(&inner).ok()?.into_kind()
            else {
                return None;
            };
            class.negate();
            if !class.iter().all(|r| {
                (r.start()..=r.end())
                    .all(|ch| matches!(ch, '\n' | '\r' | '\u{85}' | '\u{2028}' | '\u{2029}'))
            }) {
                return None;
            }
            matches!(class.ranges(), [r] if r.start() == '\n' && r.end() == '\n')
        }
        _ => return None,
    };

    // Expr::to_str only supports nodes that fancy-regex can delegate.
    // Exclude zero-count repeats too. Simplification can erase a capture
    // without renumbering the remaining groups.
    let prefix = Expr::Concat(parts);
    if prefix.has_descendant(|e| {
        !matches!(
            e,
            Expr::Assertion(Assertion::StartText)
                | Expr::Literal { .. }
                | Expr::Delegate { .. }
                | Expr::Any { .. }
                | Expr::Concat(_)
                | Expr::Group(_)
                | Expr::Alt(_)
                | Expr::Repeat { hi: 1.., .. }
        )
    }) {
        return None;
    }
    let mut short = String::new();
    prefix.to_str(&mut short, 0);
    if !single_capture(&short) {
        return None;
    }
    short.push_str(".*$");
    Some(if exact {
        Extraction::Exact(short)
    } else {
        Extraction::Guarded(short)
    })
}

pub(crate) fn evaluate(kind: SparkRegexKind, args: &[ArrayRef]) -> Result<ArrayRef> {
    let (args, positions) = args.split_at(args.len().min(3));
    let positions = positions.first();
    let arrays = args
        .iter()
        .map(|a| cast(a, &DataType::Utf8View))
        .collect::<std::result::Result<Vec<_>, _>>()?;
    // Dispatch once per batch so varying patterns keep their direct memo lookup
    // without checking for a compiled scalar on every row.
    if arrays[1].len() == 1 {
        evaluate_rows::<true>(kind, &arrays, positions)
    } else {
        evaluate_rows::<false>(kind, &arrays, positions)
    }
}

fn evaluate_rows<const SCALAR: bool>(
    kind: SparkRegexKind,
    arrays: &[ArrayRef],
    positions: Option<&ArrayRef>,
) -> Result<ArrayRef> {
    let positions = positions.map(|a| as_int32_array(a.as_ref())).transpose()?;
    let values = as_string_view_array(&arrays[0])?;
    let patterns = as_string_view_array(&arrays[1])?;
    let replacements = arrays
        .get(2)
        .map(|a| as_string_view_array(a.as_ref()))
        .transpose()?;
    // This also handles a null scalar pattern before the row loop.
    if arrays.iter().any(|a| a.null_count() == a.len()) {
        return Ok(datafusion::arrow::array::new_null_array(
            &kind.result_type(),
            values.len(),
        ));
    }
    let capacity = |t| {
        if kind.result_type() == t {
            values.len()
        } else {
            0
        }
    };
    let mut strings = StringViewBuilder::with_capacity(capacity(DataType::Utf8View));
    let mut integers = Int32Builder::with_capacity(capacity(DataType::Int32));
    let mut booleans = BooleanBuilder::with_capacity(capacity(DataType::Boolean));
    // The builder copies each result, so one scratch string suffices for the batch.
    let mut replacement_buffer = String::new();
    let mut memo = StrMemo::new();
    let mut scalar = None;
    for row in 0..values.len() {
        let r = replacements
            .map(|a| if a.len() == 1 { 0 } else { row })
            .unwrap_or(0);
        if values.is_null(row)
            || (!SCALAR && patterns.is_null(row))
            || replacements.is_some_and(|a| a.is_null(r))
            || positions.is_some_and(|a| a.is_null(row))
        {
            match kind {
                SparkRegexKind::Replace | SparkRegexKind::Substr => strings.append_null(),
                SparkRegexKind::Count | SparkRegexKind::Instr => integers.append_null(),
                SparkRegexKind::Like => booleans.append_null(),
            }
            continue;
        }
        // Compile a constant pattern on the first row that needs it. Invalid
        // patterns must not raise an error when every result is null.
        if SCALAR && scalar.is_none() {
            scalar = Some(java_regex::compile(patterns.value(0))?);
        }
        let regex = memo.resolve(scalar.as_ref(), || patterns.value(row), java_regex::compile)?;
        let value = values.value(row);
        match kind {
            SparkRegexKind::Replace => {
                let replacement = replacements
                    .ok_or_else(|| exec_datafusion_err!("regexp_replace requires a replacement"))?
                    .value(r);
                let start = match positions {
                    Some(positions) => byte_offset(value, positions.value(row))?,
                    None => 0,
                };
                strings.append_value(replace_all(
                    regex,
                    value,
                    start,
                    replacement,
                    &mut replacement_buffer,
                )?);
            }
            SparkRegexKind::Substr => {
                let found = regex.find(value).map_err(|e| exec_datafusion_err!("{e}"))?;
                strings.append_option(found.filter(|m| m.start() != m.end()).map(|m| m.as_str()));
            }
            SparkRegexKind::Like => booleans.append_value(
                regex
                    .is_match(value)
                    .map_err(|e| exec_datafusion_err!("{e}"))?,
            ),
            SparkRegexKind::Count => {
                let count =
                    java_regex::find_iter(regex, value).try_fold(0i32, |count, found| {
                        found?;
                        count
                            .checked_add(1)
                            .ok_or_else(|| exec_datafusion_err!("regexp_count overflow"))
                    })?;
                integers.append_value(count);
            }
            SparkRegexKind::Instr => {
                let found = regex.find(value).map_err(|e| exec_datafusion_err!("{e}"))?;
                let position = found.map_or(0, |m| value[..m.start()].encode_utf16().count() + 1);
                integers.append_value(
                    i32::try_from(position).map_err(|e| exec_datafusion_err!("{e}"))?,
                );
            }
        }
    }
    Ok(match kind {
        SparkRegexKind::Replace | SparkRegexKind::Substr => Arc::new(strings.finish()) as ArrayRef,
        SparkRegexKind::Count | SparkRegexKind::Instr => Arc::new(integers.finish()),
        SparkRegexKind::Like => Arc::new(booleans.finish()),
    })
}

/// The offset in bytes of a position that counts the UTF-16 code units of a string from 1, as Java
/// does. A position past the end is the end.
fn byte_offset(value: &str, position: i32) -> Result<usize> {
    let Some(mut units) = usize::try_from(position)
        .ok()
        .and_then(|position| position.checked_sub(1))
    else {
        return exec_err!("regexp_replace requires a position of at least 1, not {position}");
    };
    for (at, c) in value.char_indices() {
        if units == 0 {
            return Ok(at);
        }
        units = units.saturating_sub(c.len_utf16());
    }
    Ok(value.len())
}

/// `text` with the matches from the byte `start` on replaced, as if `text` began there.
fn replace_all<'a>(
    regex: &Regex,
    text: &'a str,
    start: usize,
    replacement: &str,
    output: &'a mut String,
) -> Result<&'a str> {
    let (skipped, value) = text.split_at(start);
    // Java replaces nothing from the end on, not even an empty match.
    if start > 0 && value.is_empty() {
        return Ok(text);
    }
    output.clear();
    output.push_str(skipped);
    let mut end = None;
    for captures in java_regex::captures_iter(regex, value) {
        let captures = captures?;
        let matched = captures
            .get(0)
            .ok_or_else(|| exec_datafusion_err!("missing regex match"))?;
        output.push_str(&value[end.unwrap_or(0)..matched.start()]);
        append_replacement(output, replacement, regex, &captures)?;
        end = Some(matched.end());
    }
    let Some(end) = end else {
        return Ok(text);
    };
    output.push_str(&value[end..]);
    Ok(output.as_str())
}

fn append_replacement(
    output: &mut String,
    replacement: &str,
    regex: &Regex,
    captures: &Captures<'_, str>,
) -> Result<()> {
    let mut chars = replacement.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '\\' => output.push(
                chars
                    .next()
                    .ok_or_else(|| exec_datafusion_err!("trailing escape in regex replacement"))?,
            ),
            '$' => {
                let first = chars
                    .next()
                    .ok_or_else(|| exec_datafusion_err!("missing group in regex replacement"))?;
                let group = if first == '{' {
                    let mut name = String::new();
                    loop {
                        match chars.next() {
                            Some('}') => break,
                            Some(c) => name.push(c),
                            None => return exec_err!("unclosed group name in regex replacement"),
                        }
                    }
                    if !regex.capture_names().flatten().any(|n| n == name) {
                        return exec_err!("unknown replacement group {name}");
                    }
                    captures.name(&name)
                } else {
                    let mut index = first
                        .to_digit(10)
                        .filter(|_| first.is_ascii_digit())
                        .ok_or_else(|| exec_datafusion_err!("invalid group in regex replacement"))?
                        as usize;
                    if index >= regex.captures_len() {
                        return exec_err!("unknown replacement group {index}");
                    }
                    while let Some(digit) = chars
                        .peek()
                        .and_then(|c| c.to_digit(10).filter(|_| c.is_ascii_digit()))
                    {
                        let Some(next) = index
                            .checked_mul(10)
                            .and_then(|i| i.checked_add(digit as usize))
                        else {
                            break;
                        };
                        if next >= regex.captures_len() {
                            break;
                        }
                        index = next;
                        chars.next();
                    }
                    captures.get(index)
                };
                if let Some(group) = group {
                    output.push_str(group.as_str());
                }
            }
            c => output.push(c),
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::StringArray;
    use datafusion::arrow::datatypes::Field;
    use datafusion_common::cast::{as_boolean_array, as_int32_array};

    use super::*;

    fn strings(values: Vec<Option<&str>>) -> ArrayRef {
        Arc::new(StringArray::from(values))
    }

    fn invoke(kind: SparkRegexKind, args: Vec<ColumnarValue>) -> Result<ColumnarValue> {
        let udf = SparkRegex::new(kind);
        let arg_fields = args
            .iter()
            .map(|a| Arc::new(Field::new("", a.data_type(), true)))
            .collect();
        let number_rows = args
            .iter()
            .find_map(|a| match a {
                ColumnarValue::Array(a) => Some(a.len()),
                _ => None,
            })
            .unwrap_or(1);
        udf.invoke_with_args(ScalarFunctionArgs {
            args,
            arg_fields,
            number_rows,
            return_field: Arc::new(Field::new("", udf.return_type(&[])?, true)),
            config_options: Default::default(),
        })
    }

    #[test]
    fn scalar_pattern_is_only_compiled_for_active_rows() -> Result<()> {
        let replace = |replacements| {
            invoke(
                SparkRegexKind::Replace,
                vec![
                    ColumnarValue::Array(strings(vec![None, Some("a")])),
                    ColumnarValue::Scalar(ScalarValue::from("[")),
                    ColumnarValue::Array(strings(replacements)),
                ],
            )
        };
        let skipped = replace(vec![Some("x"), None])?.into_array(2)?;
        assert_eq!(skipped.null_count(), 2);
        assert!(matches!(
            replace(vec![None, Some("x")]),
            Err(e) if e.to_string().contains("INVALID_PARAMETER_VALUE.PATTERN")
        ));
        let empty = evaluate(
            SparkRegexKind::Count,
            &[strings(vec![]), strings(vec![Some("[")])],
        )?;
        assert!(empty.is_empty());
        Ok(())
    }

    #[test]
    fn scalar_pattern_matches_repeated_column_after_leading_nulls() -> Result<()> {
        let values = strings(vec![None, Some("😀a"), Some("aa"), Some("z")]);
        for kind in [
            SparkRegexKind::Replace,
            SparkRegexKind::Count,
            SparkRegexKind::Substr,
            SparkRegexKind::Like,
            SparkRegexKind::Instr,
        ] {
            let run = |pattern| {
                let mut args = vec![ColumnarValue::Array(Arc::clone(&values)), pattern];
                if kind == SparkRegexKind::Replace {
                    args.push(ColumnarValue::Array(strings(vec![
                        Some("x"),
                        None,
                        Some("$1!"),
                        Some("y"),
                    ])));
                }
                invoke(kind, args)?.into_array(values.len())
            };
            let scalar = run(ColumnarValue::Scalar(ScalarValue::from("(a)")))?;
            let patterns = strings(vec![Some("(a)"); values.len()]);
            let repeated = run(ColumnarValue::Array(patterns))?;
            assert_eq!(scalar.as_ref(), repeated.as_ref(), "{kind:?}");
            let nulls = run(ColumnarValue::Scalar(ScalarValue::Utf8(None)))?;
            assert_eq!(nulls.data_type(), scalar.data_type());
            assert_eq!(nulls.null_count(), values.len());
        }
        Ok(())
    }

    #[test]
    fn reusing_a_pattern_still_checks_the_replacement_and_each_input() -> Result<()> {
        let replace = |text: &str, pattern: &str, replacement: &str| {
            let values = strings(vec![Some(text), None]);
            let actual = invoke(
                SparkRegexKind::Replace,
                vec![
                    ColumnarValue::Array(Arc::clone(&values)),
                    ColumnarValue::Scalar(ScalarValue::from(pattern)),
                    ColumnarValue::Scalar(ScalarValue::from(replacement)),
                ],
            )?
            .into_array(2)?;
            let expected = evaluate(
                SparkRegexKind::Replace,
                &[
                    values,
                    strings(vec![Some(pattern)]),
                    strings(vec![Some(replacement)]),
                ],
            )?;
            assert_eq!(
                actual.as_ref(),
                expected.as_ref(),
                "{pattern} {replacement}"
            );
            Ok::<_, datafusion_common::DataFusionError>(())
        };
        for pattern in [
            r"^id=([^;]+);.*$",
            r"^id=([^;]+);.*\z",
            r"^id=([^;]+);[^\n]*\z",
        ] {
            replace("id=1;tail", pattern, "$1")?;
            replace("id=雪;tail\r", pattern, "$1")?;
            replace("id=2;tail", pattern, "value=$1")?;
            replace("id=3;tail", pattern, "$1")?;
            for i in 0..10 {
                replace(&format!("{i}=f;"), &format!("^{i}=([^;]+);.*$"), "$1")?;
            }
            replace("id=4;tail\n", pattern, "$1")?;
        }
        Ok(())
    }

    #[test]
    fn absolute_capture_matches_java_replacement() -> Result<()> {
        let values = strings(vec![
            None,
            Some(""),
            Some("id=α;"),
            Some("id=雪;rest\r"),
            Some("id=1;abc\n"),
            Some("id=a;b\nc;tail"),
            Some("id=\n;tail"),
            Some("id=a;\u{85}b\u{2028}c\u{2029}"),
            Some("id=longer-than-an-inline-view;tail"),
            Some("ID=7;other"),
            Some("no match"),
        ]);
        for (pattern, exact) in [
            (r"\Aid=([^;]+);[^\n]*\z", true),
            (r"^id=(.*?);[^\x0a]*\z", true),
            (r"(?d)^id=([^;]+);.*\z", true),
            (r"^id=([^;]+);[^\r\n]*\z", false),
            (r"(?i)^id=([^;]+);.*\z", false),
            (r"(?s)^id=(.*?);.*\z", false),
            (r"^(id=)?[\s\S]*\z", false),
        ] {
            let args = vec![
                ColumnarValue::Array(Arc::clone(&values)),
                ColumnarValue::Scalar(ScalarValue::from(pattern)),
                ColumnarValue::Scalar(ScalarValue::from("$1")),
            ];
            let Some(extract) = extraction(&args)? else {
                return exec_err!("expected extraction for {pattern}");
            };
            assert_eq!(matches!(extract, Extraction::Exact(_)), exact, "{pattern}");
            let actual = invoke(SparkRegexKind::Replace, args)?.into_array(values.len())?;
            let expected = evaluate(
                SparkRegexKind::Replace,
                &[
                    Arc::clone(&values),
                    strings(vec![Some(pattern)]),
                    strings(vec![Some("$1")]),
                ],
            )?;
            assert_eq!(actual.as_ref(), expected.as_ref(), "{pattern}");
        }
        Ok(())
    }

    #[test]
    fn absolute_capture_requires_equivalent_prefix_and_tail() {
        for pattern in [
            r"(a).*\z",
            r"^a|(b).*\z",
            r"^(a)(b).*\z",
            r"^(a){0}(b).*\z",
            r"^(a)[^;]*\z",
            r"^(a)[^\n]+\z",
            r"^(a)[^\n]{0,2}\z",
            r"^(a).*\\z",
            r"^(a)\1.*\z",
            r"^(a)++.*\z",
            r"^(?=a)(a).*\z",
            r"(?m)^(a).*\z",
            r"^(a[.*\z",
        ] {
            assert!(absolute_extract(pattern).is_none(), "{pattern}");
        }
    }

    #[test]
    fn spark_regex_line_terminators() -> Result<()> {
        for terminator in ["\n", "\r", "\r\n", "\u{85}", "\u{2028}", "\u{2029}"] {
            let value = format!("a{terminator}");
            let values = strings(vec![Some(&value), None]);
            let pattern = strings(vec![Some("^a$")]);
            let like = evaluate(SparkRegexKind::Like, &[values.clone(), pattern.clone()])?;
            let like = as_boolean_array(&like)?;
            assert!(like.value(0));
            assert!(like.is_null(1));
            let count = evaluate(
                SparkRegexKind::Count,
                &[values.clone(), strings(vec![Some(".")])],
            )?;
            assert_eq!(as_int32_array(&count)?.value(0), 1);
            let substring = evaluate(SparkRegexKind::Substr, &[values.clone(), pattern.clone()])?;
            assert_eq!(as_string_view_array(&substring)?.value(0), "a");
            let replaced = evaluate(
                SparkRegexKind::Replace,
                &[values.clone(), pattern.clone(), strings(vec![Some("x")])],
            )?;
            assert_eq!(
                as_string_view_array(&replaced)?.value(0),
                format!("x{terminator}")
            );
            let position = evaluate(SparkRegexKind::Instr, &[values, pattern])?;
            assert_eq!(as_int32_array(&position)?.value(0), 1);
        }
        Ok(())
    }

    #[test]
    fn spark_regex_url_host_preserves_final_terminator_and_unmatched_urls() -> Result<()> {
        let pattern = r"^https?://(?:www\.)?([^/]+).*$";
        let inputs = [
            "https://google.ru/path\r",
            "http://go.mail/path\u{85}tail",
            "https://google.ru/path",
        ];
        let expected = ["google.ru\r", inputs[1], "google.ru"];
        for (value, expected) in inputs.into_iter().zip(expected) {
            let output = invoke(
                SparkRegexKind::Replace,
                vec![
                    ColumnarValue::Scalar(ScalarValue::Utf8View(Some(value.to_owned()))),
                    ColumnarValue::Scalar(ScalarValue::Utf8View(Some(pattern.to_owned()))),
                    ColumnarValue::Scalar(ScalarValue::Utf8View(Some("$1".to_owned()))),
                ],
            )?;
            let ColumnarValue::Scalar(output) = output else {
                return exec_err!("expected scalar output");
            };
            assert_eq!(output, ScalarValue::Utf8View(Some(expected.to_owned())));
        }
        let values: ArrayRef = Arc::new(StringViewArray::from(vec![Some(inputs[2]), None]));
        let args = vec![
            ColumnarValue::Array(values),
            ColumnarValue::Scalar(ScalarValue::Utf8View(Some(pattern.to_owned()))),
            ColumnarValue::Scalar(ScalarValue::Utf8View(Some("$1".to_owned()))),
        ];
        assert!(extraction(&args)?.is_some());
        let output = invoke(SparkRegexKind::Replace, args)?.into_array(2)?;
        assert_eq!(as_string_view_array(&output)?.value(0), "google.ru");
        assert!(output.is_null(1));
        let values = StringViewArray::from(vec!["https://a-very-long-example-domain.example/path"]);
        let buffers = values.data_buffers().to_vec();
        let output = invoke(
            SparkRegexKind::Replace,
            vec![
                ColumnarValue::Array(Arc::new(values)),
                ColumnarValue::Scalar(ScalarValue::Utf8View(Some(pattern.to_owned()))),
                ColumnarValue::Scalar(ScalarValue::Utf8View(Some("$1".to_owned()))),
            ],
        )?
        .into_array(1)?;
        let output = as_string_view_array(&output)?;
        assert_eq!(output.value(0), "a-very-long-example-domain.example");
        assert!(
            output
                .data_buffers()
                .iter()
                .any(|out| buffers.iter().any(|input| out.as_ptr() == input.as_ptr()))
        );
        Ok(())
    }

    #[test]
    fn spark_regex_url_host_unicode_fast_path() -> Result<()> {
        let pattern = r"^https?://(?:www.)?([^/]+)/.*$";
        let inputs = [
            Some("https://www.a-very-long-example-domain.example/€"),
            Some("https://www.a-very-long-example-domain.example/\u{a0}“text”—…"),
            Some("https://www.a-very-long-example-domain.example/普通😀"),
            Some("not a URL/€"),
            None,
        ];
        let values = StringViewArray::from(inputs.to_vec());
        let buffers = values.data_buffers().to_vec();
        let args = vec![
            ColumnarValue::Array(Arc::new(values)),
            ColumnarValue::Scalar(ScalarValue::Utf8View(Some(pattern.to_owned()))),
            ColumnarValue::Scalar(ScalarValue::Utf8View(Some("$1".to_owned()))),
        ];
        assert!(extraction(&args)?.is_some());
        for input in inputs {
            let mut scalar_args = args.clone();
            scalar_args[0] = ColumnarValue::Scalar(ScalarValue::Utf8View(input.map(str::to_owned)));
            assert!(extraction(&scalar_args)?.is_some());
        }
        let output = invoke(SparkRegexKind::Replace, args)?.into_array(inputs.len())?;
        let output = as_string_view_array(&output)?;
        assert_eq!(
            output.iter().collect::<Vec<_>>(),
            vec![
                Some("a-very-long-example-domain.example"),
                Some("a-very-long-example-domain.example"),
                Some("a-very-long-example-domain.example"),
                inputs[3],
                None,
            ]
        );
        assert!(
            output
                .data_buffers()
                .iter()
                .any(|out| { buffers.iter().any(|input| out.as_ptr() == input.as_ptr()) })
        );
        Ok(())
    }

    #[test]
    fn terminators_are_found_at_every_offset() {
        // Terminators, and lead bytes of terminators without the rest of one,
        // at every offset of a value.
        let decoys = [
            "\u{80}", "\u{a0}", "\u{2000}", "\u{2027}", "\u{202a}", "€", "—",
        ];
        for length in 0..40 {
            for at in 0..=length {
                let mut value = "a".repeat(at);
                for decoy in decoys {
                    let mut decoyed = value.clone();
                    decoyed.push_str(decoy);
                    decoyed.push_str(&"b".repeat(length - at));
                    assert!(!has_terminator(&decoyed), "{decoyed:?}");
                }
                for terminator in ["\n", "\r", "\u{85}", "\u{2028}", "\u{2029}"] {
                    let mut terminated = value.clone();
                    terminated.push_str(terminator);
                    terminated.push_str(&"b".repeat(length - at));
                    assert!(has_terminator(&terminated), "{terminated:?}");
                }
                value.push_str(&"b".repeat(length - at));
                assert!(!has_terminator(&value));
            }
        }
    }

    #[test]
    fn spark_regex_url_host_mixed_terminators() -> Result<()> {
        let pattern = r"^https?://(?:www.)?([^/]+)/.*$";
        for terminator in ["\n", "\r", "\r\n", "\u{85}", "\u{2028}", "\u{2029}"] {
            let final_terminator = format!("https://www.google.ru/path{terminator}");
            let internal_terminator = format!("https://www.go.mail/path{terminator}tail");
            let expected_final = format!("google.ru{terminator}");
            let inputs = vec![
                Some("https://www.google.ru/€\u{a0}—"),
                Some(final_terminator.as_str()),
                Some(internal_terminator.as_str()),
                Some("not a URL"),
                None,
            ];
            let args = vec![
                ColumnarValue::Array(Arc::new(StringViewArray::from(inputs.clone()))),
                ColumnarValue::Scalar(ScalarValue::Utf8View(Some(pattern.to_owned()))),
                ColumnarValue::Scalar(ScalarValue::Utf8View(Some("$1".to_owned()))),
            ];
            assert!(extraction(&args)?.is_some());
            assert_eq!(
                inputs
                    .iter()
                    .map(|s| s.is_some_and(has_terminator))
                    .collect::<Vec<_>>(),
                vec![false, true, true, false, false]
            );
            let expected = vec![
                Some("google.ru"),
                Some(expected_final.as_str()),
                inputs[2],
                inputs[3],
                None,
            ];
            for (input, expected) in inputs.iter().zip(&expected) {
                let mut scalar_args = args.clone();
                scalar_args[0] =
                    ColumnarValue::Scalar(ScalarValue::Utf8View(input.map(str::to_owned)));
                let ColumnarValue::Scalar(output) = invoke(SparkRegexKind::Replace, scalar_args)?
                else {
                    return exec_err!("expected scalar output");
                };
                assert_eq!(output, ScalarValue::Utf8View(expected.map(str::to_owned)));
            }
            let output = invoke(SparkRegexKind::Replace, args)?.into_array(inputs.len())?;
            assert_eq!(
                as_string_view_array(&output)?.iter().collect::<Vec<_>>(),
                expected
            );
            let sliced = invoke(
                SparkRegexKind::Replace,
                vec![
                    ColumnarValue::Array(Arc::new(
                        StringViewArray::from(inputs.clone()).slice(1, 3),
                    )),
                    ColumnarValue::Scalar(ScalarValue::Utf8View(Some(pattern.to_owned()))),
                    ColumnarValue::Scalar(ScalarValue::Utf8View(Some("$1".to_owned()))),
                ],
            )?
            .into_array(3)?;
            assert_eq!(
                as_string_view_array(&sliced)?.iter().collect::<Vec<_>>(),
                expected[1..4]
            );
        }
        Ok(())
    }

    #[test]
    fn terminated_rows_across_chunk_boundaries() {
        for term in ["\n", "\r", "\r\n", "\u{85}", "\u{2028}", "\u{2029}"] {
            let text = format!("a long string with {term} in it");
            for at in [0, 31, 63, 64, 127, 128, 192] {
                let mut inputs = vec![Some("a long string with no line break"); 193];
                inputs[8] = None;
                inputs[42] = Some("short");
                inputs[at] = Some(text.as_str());
                assert_eq!(
                    terminated_rows(&StringViewArray::from(inputs)),
                    vec![at as u32]
                );
            }
        }
    }

    #[test]
    fn terminator_search_checks_only_referenced_values() -> Result<()> {
        let clean = "one long ordinary value";
        for terminator in [
            "\n", "\r", "\r\n", "\u{85}", "\u{2028}", "\u{2029}", "€", "\u{a0}",
        ] {
            let mut builder = StringViewBuilder::new();
            let other = format!("{clean}{terminator}");
            let first = builder.append_block(clean.as_bytes().to_vec().into());
            let second = builder.append_block(other.as_bytes().to_vec().into());
            // Repeated, overlapping and out-of-order views. A hit can also
            // be outside the range of a view or outside the selected slice.
            for i in 0..128 {
                match i {
                    0 | 37 | 127 => builder.try_append_view(second, 0, other.len() as u32)?,
                    4 => builder.append_null(),
                    5 => builder.append_value(""),
                    i if i % 2 == 0 => builder.try_append_view(first, 0, clean.len() as u32)?,
                    _ => builder.try_append_view(second, 1, clean.len() as u32 - 1)?,
                }
            }
            let values = builder.finish();
            for (start, len) in [(0, 128), (1, 126), (38, 80), (37, 1), (0, 0)] {
                let values = values.slice(start, len);
                let expected = values
                    .iter()
                    .enumerate()
                    .filter(|(_, s)| s.is_some_and(has_terminator))
                    .map(|(i, _)| i as u32)
                    .collect::<Vec<_>>();
                assert_eq!(terminated_rows(&values), expected, "{terminator:?}");
            }
        }
        Ok(())
    }

    #[test]
    fn extraction_checks_inline_rows_even_when_buffers_are_clean() -> Result<()> {
        let pattern = "^x:([^:]+):.*$";
        let long = "x:long-key-which-is-shared:tail";
        let mut inputs = vec![Some(long); 256];
        inputs[0] = None;
        inputs[65] = Some("x:k:x\r");
        inputs[127] = Some("x:k:x\u{85}");
        inputs[194] = Some("x:k:x\u{2028}");
        inputs[255] = Some("x:k:x\nend");
        let values = StringViewArray::from(inputs.clone());
        let result = invoke(
            SparkRegexKind::Replace,
            vec![
                ColumnarValue::Array(Arc::new(values)),
                ColumnarValue::Scalar(ScalarValue::Utf8View(Some(pattern.to_owned()))),
                ColumnarValue::Scalar(ScalarValue::Utf8View(Some("$1".to_owned()))),
            ],
        )?
        .into_array(inputs.len())?;
        let result = as_string_view_array(&result)?;
        assert!(result.is_null(0));
        assert_eq!(result.value(1), "long-key-which-is-shared");
        assert_eq!(result.value(65), "k\r");
        assert_eq!(result.value(127), "k\u{85}");
        assert_eq!(result.value(194), "k\u{2028}");
        assert_eq!(result.value(255), "x:k:x\nend");
        Ok(())
    }

    #[test]
    fn rows_that_share_a_string_get_what_each_would() -> Result<()> {
        let values = [
            Some("https://www.example.com/a/page?of=them"),
            Some("https://example.org/with/a/line\u{2028}separator"),
            Some("no address, but long enough for a buffer"),
            Some("http://a/"),
            Some(""),
            None,
        ];
        let rows = (0..4096).map(|row| (row * 5 + row / 11) % values.len());
        let plain = strings(rows.clone().map(|row| values[row]).collect());
        let shared = take(
            &StringViewArray::from(values.to_vec()),
            &UInt32Array::from_iter_values(rows.map(|row| row as u32)),
            None,
        )?;
        for (kind, pattern, replacement) in [
            (
                SparkRegexKind::Replace,
                r"^https?://(?:www\.)?([^/]+)/.*$",
                Some("$1"),
            ),
            (SparkRegexKind::Replace, "a(.)", Some("<$1>")),
            (SparkRegexKind::Count, "[a-e]", None),
            (SparkRegexKind::Substr, "/[a-z]+", None),
            (SparkRegexKind::Like, "example", None),
            (SparkRegexKind::Instr, "a", None),
        ] {
            let result = |values: &ArrayRef| {
                let literal = |value: &str| {
                    let value = Some(value.to_owned());
                    ColumnarValue::Scalar(match values.data_type() {
                        DataType::Utf8View => ScalarValue::Utf8View(value),
                        _ => ScalarValue::Utf8(value),
                    })
                };
                let mut args = vec![ColumnarValue::Array(values.clone()), literal(pattern)];
                args.extend(replacement.map(literal));
                invoke(kind, args)?.into_array(values.len())
            };
            assert_eq!(&result(&shared)?, &result(&plain)?, "{kind:?} {pattern}");
        }
        Ok(())
    }

    #[test]
    fn spark_regex_column_patterns_and_nulls() -> Result<()> {
        let result = evaluate(
            SparkRegexKind::Like,
            &[
                strings(vec![Some("a\r"), Some("a\r"), Some("b"), None]),
                strings(vec![Some("^a$"), Some("(?d)^a$"), None, Some("[")]),
            ],
        )?;
        let result = as_boolean_array(&result)?;
        assert_eq!(
            result.iter().collect::<Vec<_>>(),
            vec![Some(true), Some(false), None, None]
        );
        assert!(
            evaluate(
                SparkRegexKind::Like,
                &[strings(vec![Some("a")]), strings(vec![Some("[")])]
            )
            .is_err()
        );
        let empty = evaluate(
            SparkRegexKind::Count,
            &[strings(vec![]), strings(vec![Some(".")])],
        )?;
        assert_eq!(empty.len(), 0);
        Ok(())
    }

    #[test]
    fn spark_regex_java_replacement_groups_and_empty_matches() -> Result<()> {
        let regex = java_regex::compile("(?<letter>a)(b)?")?;
        let mut buffer = String::new();
        assert_eq!(
            replace_all(&regex, "a", 0, "$10-${letter}-$2-\\$-\\\\", &mut buffer)?,
            "a0-a--$-\\"
        );
        assert!(replace_all(&regex, "a", 0, "$3", &mut buffer).is_err());
        assert!(replace_all(&regex, "a", 0, "${missing}", &mut buffer).is_err());
        assert!(replace_all(&regex, "a", 0, "\\", &mut buffer).is_err());
        assert_eq!(replace_all(&regex, "z", 0, "$3", &mut buffer)?, "z");
        assert_eq!(
            replace_all(&java_regex::compile("a*")?, "a", 0, "x", &mut buffer)?,
            "xx"
        );
        assert_eq!(
            replace_all(&java_regex::compile("^")?, "abc", 0, "!", &mut buffer)?,
            "!abc"
        );
        assert_eq!(replace_all(&regex, "a", 0, "", &mut buffer)?, "");
        assert_eq!(replace_all(&regex, "un", 0, "$3", &mut buffer)?, "un");
        let count = evaluate(
            SparkRegexKind::Count,
            &[strings(vec![Some("a")]), strings(vec![Some("a*")])],
        )?;
        assert_eq!(as_int32_array(&count)?.value(0), 2);
        let substring = evaluate(
            SparkRegexKind::Substr,
            &[strings(vec![Some("a")]), strings(vec![Some("^")])],
        )?;
        assert!(substring.is_null(0));
        let position = evaluate(
            SparkRegexKind::Instr,
            &[strings(vec![Some("😀a\r")]), strings(vec![Some("a$")])],
        )?;
        assert_eq!(as_int32_array(&position)?.value(0), 3);
        Ok(())
    }
}
