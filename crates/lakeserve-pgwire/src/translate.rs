//! The PostgreSQL syntax that clients and ORMs send, rewritten into the Spark SQL that Lakeserve
//! parses. The rewrite is token by token and leaves everything else as written:
//!
//! - `"ident"` becomes `` `ident` ``, and the schema `public` the session's database.
//! - Strings in any of PostgreSQL's quotes become Spark strings of the same value.
//! - `x::type` keeps Spark's `::` with the type named as Spark names it.
//! - `$n` becomes the bound value as a literal of its type.
//! - `~`, `~*`, `!~` and `!~*` become `RLIKE`; `EXTRACT(EPOCH FROM x)`, `ARRAY[...]` and a few
//!   functions become their Spark equivalents.
//! - Column types in `CREATE TABLE` and `ALTER TABLE` become Iceberg's, and constraints that
//!   Lakeserve cannot enforce are dropped with a notice.
//!
//! What has no equivalent fails with `feature_not_supported`: `RETURNING`, `ON CONFLICT`, row
//! locks, temporary tables and the like.

use std::collections::HashMap;

use crate::error::PgError;
use crate::lexer::{Kind, Token, significant, tokenize};
use crate::types::{PG_TEXT, oid, spark_string, typed_literal};

/// A statement rewritten into Spark SQL, with notices for the client about what changed.
#[derive(Debug)]
pub(crate) struct Translation {
    pub sql: String,
    pub notices: Vec<PgError>,
}

/// What `$n` becomes in a translated statement.
pub(crate) trait Params: Sync {
    fn literal(&self, n: usize) -> Result<String, PgError>;
}

/// The error of a statement that names a parameter it was not given.
fn no_parameter(n: usize) -> PgError {
    PgError::new(
        crate::error::code::UNDEFINED_PARAMETER,
        format!("there is no parameter ${n}"),
    )
}

/// No parameters: a statement that names one fails.
#[cfg(test)]
pub(crate) struct NoParams;

#[cfg(test)]
impl Params for NoParams {
    fn literal(&self, n: usize) -> Result<String, PgError> {
        Err(no_parameter(n))
    }
}

impl Params for Vec<String> {
    fn literal(&self, n: usize) -> Result<String, PgError> {
        n.checked_sub(1)
            .and_then(|i| self.get(i))
            .cloned()
            .ok_or_else(|| no_parameter(n))
    }
}

/// `name` as a Spark identifier in backticks.
pub(crate) fn quote_identifier(name: &str) -> String {
    format!("`{}`", name.replace('`', "``"))
}

/// The Spark type of a PostgreSQL type written as `tokens` (significant tokens from the type's
/// first word), with how many tokens it takes and its PostgreSQL type, if it is one that
/// PostgreSQL clients write; `None` if the first token names no PostgreSQL type, as Spark's own
/// type names do not, which then pass through as written.
pub(crate) fn map_type(tokens: &[Token<'_>]) -> Option<(String, usize, u32)> {
    let mut i = 0;
    // A type of the catalog's schema.
    if tokens.len() > 2 && tokens[0].is("pg_catalog") && tokens[1].kind == Kind::Period {
        i = 2;
    }
    let first = tokens.get(i)?;
    let name = match first.kind {
        Kind::Word => first.text.to_ascii_lowercase(),
        Kind::QuotedIdent => first.value().into_owned(),
        _ => return None,
    };
    let word = |j: usize, w: &str| tokens.get(j).is_some_and(|t| t.is(w));
    i += 1;
    let (spark, oid): (String, u32) = match name.as_str() {
        "smallint" | "int2" | "smallserial" | "serial2" => ("SMALLINT".into(), oid::INT2),
        "integer" | "int" | "int4" | "serial" | "serial4" => ("INT".into(), oid::INT4),
        "bigint" | "int8" | "bigserial" | "serial8" => ("BIGINT".into(), oid::INT8),
        "real" | "float4" => ("FLOAT".into(), oid::FLOAT4),
        "float8" => ("DOUBLE".into(), oid::FLOAT8),
        "double" if word(i, "precision") => {
            i += 1;
            ("DOUBLE".into(), oid::FLOAT8)
        }
        "float" => {
            let (args, used) = type_arguments(&tokens[i..]);
            i += used;
            match args.first() {
                Some(p) if *p <= 24 => ("FLOAT".into(), oid::FLOAT4),
                _ => ("DOUBLE".into(), oid::FLOAT8),
            }
        }
        "numeric" | "decimal" => {
            let (args, used) = type_arguments(&tokens[i..]);
            i += used;
            // [`map_type_checked`] refuses what Lakeserve's decimals cannot hold.
            let spark = match args.as_slice() {
                [p] => format!("DECIMAL({p},0)"),
                [p, s] => format!("DECIMAL({p},{s})"),
                _ => "DECIMAL(38,18)".into(),
            };
            (spark, oid::NUMERIC)
        }
        "money" => ("DECIMAL(19,2)".into(), oid::NUMERIC),
        "boolean" | "bool" => ("BOOLEAN".into(), oid::BOOL),
        "text" | "citext" | "name" | "bpchar" | "xml" | "inet" | "cidr" | "macaddr"
        | "regclass" | "regtype" | "regproc" | "regnamespace" => ("STRING".into(), oid::TEXT),
        "varchar" | "char" | "character" | "nchar" => {
            if word(i, "varying") {
                i += 1;
            }
            let (_, used) = type_arguments(&tokens[i..]);
            i += used;
            ("STRING".into(), oid::VARCHAR)
        }
        "uuid" => ("STRING".into(), oid::UUID),
        "json" => ("STRING".into(), oid::JSON),
        "jsonb" => ("STRING".into(), oid::JSONB),
        "bytea" => ("BINARY".into(), oid::BYTEA),
        "oid" => ("BIGINT".into(), oid::OID),
        "date" => ("DATE".into(), oid::DATE),
        "time" | "timestamp" | "timestamptz" | "timetz" => {
            let (_, used) = type_arguments(&tokens[i..]);
            i += used;
            let mut zoned = name.ends_with("tz");
            if word(i, "with") && word(i + 1, "time") && word(i + 2, "zone") {
                zoned = true;
                i += 3;
            } else if word(i, "without") && word(i + 1, "time") && word(i + 2, "zone") {
                i += 3;
            }
            match (name.starts_with("timestamp"), zoned) {
                (true, true) => ("TIMESTAMP".into(), oid::TIMESTAMPTZ),
                (true, false) => ("TIMESTAMP_NTZ".into(), oid::TIMESTAMP),
                (false, false) => ("TIME".into(), oid::TIME),
                // Spark has no time with a time zone; its time is the nearest.
                (false, true) => ("TIME".into(), oid::TIME),
            }
        }
        // A bare `INTERVAL` is a calendar interval, whose months, days and time stay apart.
        "interval" => ("INTERVAL".into(), oid::INTERVAL),
        _ => return None,
    };
    // `type[]`, `type[n]` or `type ARRAY`. As in PostgreSQL, more brackets, `type[][3]`, name
    // the same array type: an array's dimensions are not part of its type.
    let mut array = false;
    loop {
        if tokens.get(i).is_some_and(|t| t.kind == Kind::LeftBracket) {
            let close = tokens[i..]
                .iter()
                .position(|t| t.kind == Kind::RightBracket)?;
            i += close + 1;
        } else if word(i, "array") {
            i += 1;
        } else {
            break;
        }
        array = true;
    }
    if !array {
        return Some((spark, i, oid));
    }
    let oid = crate::types::type_info(oid).map_or(oid::TEXT_ARRAY, |t| {
        if t.array != 0 {
            t.array
        } else {
            oid::TEXT_ARRAY
        }
    });
    Some((format!("ARRAY<{spark}>"), i, oid))
}

/// [`map_type`], failing for a type modifier that Lakeserve's type cannot honor, rather than
/// changing it: a `numeric` holds 1 to 38 digits, and a scale from 0 to its precision.
pub(crate) fn map_type_checked(
    tokens: &[Token<'_>],
) -> Result<Option<(String, usize, u32)>, PgError> {
    let Some(mapped) = map_type(tokens) else {
        return Ok(None);
    };
    let i = if tokens.len() > 2 && tokens[0].is("pg_catalog") && tokens[1].kind == Kind::Period {
        2
    } else {
        0
    };
    let name = tokens[i].value().to_ascii_lowercase();
    let (args, _) = type_arguments(&tokens[i + 1..]);
    match name.as_str() {
        "numeric" | "decimal" => {
            let valid = match args.as_slice() {
                [] => true,
                [p] => (1..=38).contains(p),
                [p, s] => (1..=38).contains(p) && s <= p,
                _ => false,
            };
            if !valid {
                return Err(PgError::unsupported(format!(
                    "the type numeric({}) is not supported by Lakeserve",
                    args.iter().map(u32::to_string).collect::<Vec<_>>().join(",")
                ))
                .with_hint(
                    "Lakeserve's decimals hold 1 to 38 digits, with a scale from 0 to their precision",
                ));
            }
        }
        "float" if args.first().is_some_and(|p| !(1..=53).contains(p)) => {
            return Err(PgError::new(
                crate::error::code::INVALID_PARAMETER_VALUE,
                "precision for type float must be between 1 and 53 bits",
            ));
        }
        _ => {}
    }
    Ok(Some(mapped))
}

/// Whether `tokens` start with a `numeric` without a precision, which in PostgreSQL holds any
/// number exactly.
fn bare_numeric(tokens: &[Token<'_>]) -> bool {
    map_type(tokens).is_some_and(|(_, used, oid)| {
        oid == oid::NUMERIC
            && tokens[used - 1].is_identifier()
            && matches!(
                tokens[used - 1].value().to_ascii_lowercase().as_str(),
                "numeric" | "decimal"
            )
    })
}

/// A number written in decimal digits as a Spark decimal of exactly its digits, or `None` for
/// a number in another form; more digits than Lakeserve's decimals hold fail.
fn number_decimal(text: &str) -> Result<Option<String>, PgError> {
    let digits = text.replace('_', "");
    if digits.bytes().any(|b| b == b'e' || b == b'E')
        && digits
            .bytes()
            .all(|b| b.is_ascii_digit() || matches!(b, b'.' | b'e' | b'E' | b'+' | b'-'))
    {
        // An exponent sets the digits of the number it makes, as PostgreSQL reads it.
        return typed_literal(oid::NUMERIC, &digits).map_err(|error| {
            if error.code == crate::error::code::NUMERIC_VALUE_OUT_OF_RANGE {
                PgError::unsupported(format!(
                    "the numeric {text} is not supported by Lakeserve: its decimals hold at most 38 digits"
                ))
            } else {
                error
            }
        });
    }
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit() || b == b'.') {
        return Ok(None);
    }
    let digits = if digits.starts_with('.') {
        format!("0{digits}")
    } else {
        digits
    };
    let (int_part, frac_part) = digits.split_once('.').unwrap_or((&digits, ""));
    let scale = frac_part.len();
    let precision = (int_part.trim_start_matches('0').len() + scale).max(1);
    if precision > 38 {
        return Err(PgError::unsupported(format!(
            "the numeric {text} is not supported by Lakeserve: its decimals hold at most 38 digits"
        )));
    }
    Ok(Some(format!(
        "CAST('{digits}' AS DECIMAL({precision},{scale}))"
    )))
}

/// An integer constant as a Spark literal of the integer type `oid`, if it fits it.
fn integer_literal(text: &str, oid: u32) -> Option<String> {
    if !text.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    match oid {
        oid::INT2 => text.parse::<i16>().ok().map(|n| format!("{n}S")),
        oid::INT4 => text.parse::<i32>().ok().map(|n| n.to_string()),
        oid::INT8 => text.parse::<i64>().ok().map(|n| format!("{n}L")),
        _ => None,
    }
}

/// Whether a parameter's literal is a decimal of exactly its digits, as a bound numeric is.
fn is_decimal_literal(literal: &str) -> bool {
    literal.starts_with("CAST('") && literal.contains("' AS DECIMAL(") && literal.ends_with("))")
}

/// The case in which PostgreSQL writes a name of a month or a day, or AM and PM.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Case {
    Upper,
    Lower,
    Capitalized,
}

/// A part of a PostgreSQL date and time template.
#[derive(Debug, PartialEq, Eq)]
enum TemplatePart {
    Literal(String),
    /// A field, as Spark's pattern letters write it; with `pad`, a name that PostgreSQL pads
    /// to nine characters.
    Field {
        spark: &'static str,
        case: Case,
        pad: bool,
    },
}

/// Whether `text` starts with the ASCII `prefix`, in any case. A match ends on a character's
/// boundary, since the bytes it matches are ASCII.
fn starts_ignoring_case(text: &str, prefix: &str) -> bool {
    text.as_bytes()
        .get(..prefix.len())
        .is_some_and(|start| start.eq_ignore_ascii_case(prefix.as_bytes()))
}

/// The parts of a PostgreSQL date and time template, as `to_char`, `to_date` and
/// `to_timestamp` take it; what has no equivalent in Spark's patterns fails.
fn pg_template(format: &str) -> Result<Vec<TemplatePart>, PgError> {
    // PostgreSQL's pattern, Spark's letters, and Spark's letters with FM.
    const NUMERIC: &[(&str, &str, &str)] = &[
        ("HH24", "HH", "H"),
        ("HH12", "hh", "h"),
        ("HH", "hh", "h"),
        ("MI", "mm", "m"),
        ("SS", "ss", "s"),
        ("MS", "SSS", "SSS"),
        ("US", "SSSSSS", "SSSSSS"),
        ("YYYY", "yyyy", "y"),
        ("YY", "yy", "yy"),
        ("MM", "MM", "M"),
        ("DDD", "DDD", "D"),
        ("DD", "dd", "d"),
        ("Q", "Q", "Q"),
    ];
    const NAMES: &[(&str, &str, bool)] = &[
        ("MONTH", "MMMM", true),
        ("MON", "MMM", false),
        ("DAY", "EEEE", true),
        ("DY", "EEE", false),
        ("AM", "a", false),
        ("PM", "a", false),
    ];
    const UNSUPPORTED: &[&str] = &[
        "Y,YYY", "IYYY", "IYY", "IDDD", "SSSSS", "SSSS", "A.M.", "P.M.", "B.C.", "A.D.", "TZH",
        "TZM", "YYY", "IW", "ID", "IY", "WW", "TZ", "OF", "CC", "RM", "BC", "AD", "TH", "FX", "W",
        "J", "D", "Y", "I",
    ];
    let unsupported = |what: &str| {
        PgError::unsupported(format!(
            "the template pattern {what} is not supported by Lakeserve"
        ))
    };
    let mut parts = Vec::new();
    let mut literal = String::new();
    let mut rest = format;
    while let Some(c) = rest.chars().next() {
        if c == '"' {
            let mut chars = rest[1..].char_indices();
            let mut end = rest.len();
            while let Some((k, c)) = chars.next() {
                match c {
                    '\\' => {
                        if let Some((_, escaped)) = chars.next() {
                            literal.push(escaped);
                        }
                    }
                    '"' => {
                        end = k + 2;
                        break;
                    }
                    c => literal.push(c),
                }
            }
            rest = &rest[end..];
            continue;
        }
        let fill = starts_ignoring_case(rest, "fm");
        let at = if fill { &rest[2..] } else { rest };
        let starts = |pattern: &str| starts_ignoring_case(at, pattern);
        let mut part = None;
        // The longest pattern that the template goes on with.
        let field = NAMES
            .iter()
            .filter(|(n, ..)| starts(n))
            .map(|(n, s, pad)| (*n, *s, *s, *pad))
            .chain(
                NUMERIC
                    .iter()
                    .filter(|(n, ..)| starts(n))
                    .map(|(n, s, fm)| (*n, if fill { *fm } else { *s }, *s, false)),
            )
            .max_by_key(|(n, ..)| n.len());
        let refused = UNSUPPORTED
            .iter()
            .filter(|p| starts(p))
            .max_by_key(|p| p.len());
        if let Some(pattern) = refused
            && field.is_none_or(|(n, ..)| n.len() < pattern.len())
        {
            return Err(unsupported(pattern));
        }
        if let Some((pattern, spark, letters, pad)) = field {
            let written = &at[..pattern.len()];
            let mut chars = written.chars();
            let case = match (chars.next(), chars.next()) {
                (Some(a), Some(b)) if a.is_ascii_uppercase() && b.is_ascii_lowercase() => {
                    Case::Capitalized
                }
                (Some(a), _) if a.is_ascii_lowercase() => Case::Lower,
                _ => Case::Upper,
            };
            let name = letters.starts_with(['M', 'E', 'a']) && letters != "MM" && letters != "M";
            part = Some((
                TemplatePart::Field {
                    spark,
                    case: if name { case } else { Case::Upper },
                    pad: pad && !fill,
                },
                pattern.len(),
            ));
        }
        match part {
            Some((field, len)) => {
                let after = &at[len..];
                if starts_ignoring_case(after, "th") {
                    return Err(unsupported("TH"));
                }
                if !literal.is_empty() {
                    parts.push(TemplatePart::Literal(std::mem::take(&mut literal)));
                }
                parts.push(field);
                rest = after;
            }
            None if fill => rest = &rest[2..],
            None => {
                literal.push(c);
                rest = &rest[c.len_utf8()..];
            }
        }
    }
    if !literal.is_empty() {
        parts.push(TemplatePart::Literal(literal));
    }
    Ok(parts)
}

/// `to_char(x, format)` of a date or a timestamp `x`, written as Spark's `date_format`.
fn to_char(x: &str, format: &str) -> Result<String, PgError> {
    let parts = pg_template(format)?;
    let numeric = format.split('"').step_by(2).any(|s| s.contains(['9', '0']));
    if numeric
        || !parts
            .iter()
            .any(|p| matches!(p, TemplatePart::Field { .. }))
    {
        return Err(
            PgError::unsupported("to_char of a number is not supported by Lakeserve")
                .with_hint("use format_number, or cast the number to text"),
        );
    }
    let pieces: Vec<String> = parts
        .iter()
        .map(|part| match part {
            TemplatePart::Literal(text) => spark_string(text),
            TemplatePart::Field { spark, case, pad } => {
                let mut piece = format!("date_format({x}, '{spark}')");
                match case {
                    Case::Upper if matches!(*spark, "MMM" | "MMMM" | "EEE" | "EEEE") => {
                        piece = format!("upper({piece})")
                    }
                    Case::Lower => piece = format!("lower({piece})"),
                    _ => {}
                }
                if *pad {
                    piece = format!("rpad({piece}, 9, ' ')");
                }
                piece
            }
        })
        .collect();
    Ok(match pieces.as_slice() {
        [one] => one.clone(),
        _ => format!("concat({})", pieces.join(", ")),
    })
}

/// Spark's pattern for parsing what a PostgreSQL template describes, as `to_date` and
/// `to_timestamp` take it.
fn spark_parse_pattern(format: &str) -> Result<String, PgError> {
    let mut pattern = String::new();
    for part in pg_template(format)? {
        match part {
            TemplatePart::Field { spark, .. } => pattern.push_str(spark),
            TemplatePart::Literal(text) => {
                for c in text.chars() {
                    if c.is_ascii_alphabetic() {
                        pattern.push('\'');
                        pattern.push(c);
                        pattern.push('\'');
                    } else if c == '\'' {
                        pattern.push_str("''");
                    } else {
                        pattern.push(c);
                    }
                }
            }
        }
    }
    Ok(pattern)
}

/// A replacement of PostgreSQL's `regexp_replace`, where `\\1` names a group and `\\&` the
/// match, as Spark's writes it, with `$1` and `$0`.
fn spark_replacement(replacement: &str) -> String {
    let mut out = String::with_capacity(replacement.len());
    let mut chars = replacement.chars();
    while let Some(c) = chars.next() {
        match c {
            '\\' => match chars.next() {
                Some(d @ '1'..='9') => {
                    out.push('$');
                    out.push(d);
                }
                Some('&') => out.push_str("$0"),
                Some('\\') | None => out.push_str("\\\\"),
                Some(other) => {
                    out.push_str("\\\\");
                    out.push(other);
                }
            },
            '$' => out.push_str("\\$"),
            c => out.push(c),
        }
    }
    out
}

/// How many tokens a type of text takes at the front of `tokens` (`text`, `varchar(n)`,
/// `character varying`, `char(n)`, `bpchar`, `citext`), if they start with one that is not an
/// array: what PostgreSQL casts to as text.
fn text_target(tokens: &[Token<'_>]) -> Option<usize> {
    let offset = if tokens.len() > 2 && tokens[0].is("pg_catalog") && tokens[1].kind == Kind::Period
    {
        2
    } else {
        0
    };
    let first = tokens.get(offset)?;
    let text = ["text", "varchar", "character", "char", "bpchar", "citext"]
        .iter()
        .any(|name| first.is(name));
    let (_, used, oid) = map_type(tokens)?;
    (text && matches!(oid, oid::TEXT | oid::VARCHAR)).then_some(used)
}

/// Whether the casts to text of a statement may write PostgreSQL's text, which is a function
/// of PostgreSQL sessions: not in what Lakeserve keeps for other sessions to evaluate, as a
/// view or a column's default.
fn casts_to_text(tokens: &[Token<'_>]) -> bool {
    match tokens.first() {
        Some(first) if first.is("alter") => false,
        Some(first) if first.is("create") => {
            let head = || tokens.iter().take(6);
            if head().any(|t| t.is("view")) {
                head().any(|t| t.is("temp") || t.is("temporary"))
            } else {
                !tokens
                    .iter()
                    .any(|t| t.is("default") || t.is("generated") || t.is("function"))
            }
        }
        _ => true,
    }
}

/// The casts `x::text` of a statement that write PostgreSQL's text, by the index of their
/// operand's first token: the index of their `::` and of the token after their type. A constant
/// string is its own text.
fn text_casts(tokens: &[Token<'_>]) -> HashMap<usize, (usize, usize)> {
    let mut casts = HashMap::new();
    if !casts_to_text(tokens) {
        return casts;
    }
    for (colon, token) in tokens.iter().enumerate() {
        if token.kind != Kind::DoubleColon {
            continue;
        }
        let Some(used) = text_target(&tokens[colon + 1..]) else {
            continue;
        };
        let Some(mut start) = operand_start(tokens, colon) else {
            continue;
        };
        // A typed string, `INTERVAL '1 day'`, is one operand.
        if tokens[start].kind == Kind::String
            && let Some(typed) = (start.saturating_sub(4)..start).find(|&k| {
                tokens[k].kind == Kind::Word
                    && map_type(&tokens[k..]).is_some_and(|(_, used, _)| k + used == start)
            })
        {
            start = typed;
        } else if start + 1 == colon && tokens[start].kind == Kind::String {
            continue;
        }
        casts.entry(start).or_insert((colon, colon + 1 + used));
    }
    casts
}

/// Whether a regular expression has a group that captures, whose match `substring` gives
/// rather than the whole match.
fn regex_has_group(pattern: &str) -> bool {
    let mut chars = pattern.chars().peekable();
    let mut class = false;
    while let Some(c) = chars.next() {
        match c {
            '\\' => {
                chars.next();
            }
            '[' if !class => {
                class = true;
                // A `]` first in a class is one of its characters.
                if chars.peek() == Some(&'^') {
                    chars.next();
                }
                if chars.peek() == Some(&']') {
                    chars.next();
                }
            }
            ']' if class => class = false,
            '(' if !class && chars.peek() != Some(&'?') => return true,
            _ => {}
        }
    }
    false
}

/// The value of a Spark string literal as [`spark_string`] writes it, if `literal` is one.
fn spark_string_value(literal: &str) -> Option<String> {
    let inner = literal.strip_prefix('\'')?.strip_suffix('\'')?;
    let mut value = String::with_capacity(inner.len());
    let mut chars = inner.chars();
    while let Some(c) = chars.next() {
        match c {
            '\\' => value.push(chars.next()?),
            '\'' => return None,
            c => value.push(c),
        }
    }
    Some(value)
}

/// The numbers of a type's `(p, s)`, if it has them, and how many tokens they take.
fn type_arguments(tokens: &[Token<'_>]) -> (Vec<u32>, usize) {
    if tokens.first().is_none_or(|t| t.kind != Kind::LeftParen) {
        return (vec![], 0);
    }
    let mut args = Vec::new();
    for (j, token) in tokens.iter().enumerate().skip(1) {
        match token.kind {
            Kind::Number => args.push(token.text.parse().unwrap_or(0)),
            Kind::Comma => {}
            Kind::RightParen => return (args, j + 1),
            _ => return (vec![], 0),
        }
    }
    (vec![], 0)
}

/// The keyword of a statement's first token, in lower case.
pub(crate) fn first_keyword(sql: &str) -> String {
    significant(sql)
        .ok()
        .and_then(|tokens| {
            tokens
                .first()
                .filter(|t| t.kind == Kind::Word)
                .map(|t| t.text.to_ascii_lowercase())
        })
        .unwrap_or_default()
}

/// Whether `sql` returns rows: a query, or a command that lists something.
pub(crate) fn returns_rows(sql: &str) -> bool {
    matches!(
        first_keyword(sql).as_str(),
        "select"
            | "with"
            | "values"
            | "table"
            | "from"
            | "show"
            | "describe"
            | "desc"
            | "explain"
            | "list"
    )
}

/// Whether Lakeserve can tell the rows of `sql` without running it: a query, as opposed to a
/// command that lists something.
pub(crate) fn is_query(sql: &str) -> bool {
    matches!(
        first_keyword(sql).as_str(),
        "select" | "with" | "values" | "table" | "from"
    )
}

/// The tag of a `CommandComplete` for `sql`, which affected or returned `rows` rows.
pub(crate) fn command_tag(sql: &str, rows: u64) -> String {
    let tokens = significant(sql).unwrap_or_default();
    let words: Vec<String> = tokens
        .iter()
        .take_while(|t| t.kind == Kind::Word)
        .take(6)
        .map(|t| t.text.to_ascii_uppercase())
        .collect();
    let first = words.first().map(String::as_str).unwrap_or("");
    match first {
        "SELECT" | "WITH" | "VALUES" | "TABLE" | "FROM" | "SHOW" | "DESCRIBE" | "DESC"
        | "EXPLAIN" | "LIST" => {
            if first == "SHOW" && tokens.len() == 2 {
                "SHOW".into()
            } else {
                format!("SELECT {rows}")
            }
        }
        "INSERT" => format!("INSERT 0 {rows}"),
        "UPDATE" | "DELETE" | "MERGE" | "COPY" => format!("{first} {rows}"),
        "CREATE" | "DROP" | "ALTER" | "TRUNCATE" => {
            // `CREATE OR REPLACE VIEW` is `CREATE VIEW`; `CREATE TABLE` stays two words.
            let object = words
                .iter()
                .skip(1)
                .find(|w| {
                    !matches!(
                        w.as_str(),
                        "OR" | "REPLACE"
                            | "TEMP"
                            | "TEMPORARY"
                            | "GLOBAL"
                            | "UNLOGGED"
                            | "EXTERNAL"
                    )
                })
                .map(String::as_str);
            match (first, object) {
                ("TRUNCATE", _) => "TRUNCATE TABLE".into(),
                (_, Some("DATABASE" | "NAMESPACE")) => format!("{first} SCHEMA"),
                (_, Some(object)) => format!("{first} {object}"),
                (_, None) => first.into(),
            }
        }
        "USE" | "SET" | "RESET" => "SET".into(),
        "" => "OK".into(),
        other => other.into(),
    }
}

/// `x = ANY(array)` or `x <> ALL(array)`, which Spark writes `[NOT] array_contains(array, x)`:
/// the indexes of the operator and of the parentheses around the array.
#[derive(Clone, Debug)]
struct Membership {
    operator: usize,
    open: usize,
    close: usize,
    negated: bool,
}

/// The `ANY` and `ALL` comparisons with an array in `tokens`, by the index of their left
/// operand's first token. A comparison with a subquery is left as written.
fn array_memberships(tokens: &[Token<'_>]) -> Result<HashMap<usize, Membership>, PgError> {
    let mut memberships = HashMap::new();
    for (j, token) in tokens.iter().enumerate() {
        if !(token.is("any") || token.is("all") || token.is("some")) || j == 0 {
            continue;
        }
        let operator = j - 1;
        if tokens[operator].kind != Kind::Operator
            || tokens.get(j + 1).is_none_or(|t| t.kind != Kind::LeftParen)
            || tokens
                .get(j + 2)
                .is_some_and(|t| t.is("select") || t.is("with"))
        {
            continue;
        }
        let negated = match (token.is("all"), tokens[operator].text) {
            (false, "=") => false,
            (true, "<>" | "!=") => true,
            (_, op) => {
                return Err(PgError::unsupported(format!(
                    "{op} {} with an array is not supported by Lakeserve",
                    token.text.to_ascii_uppercase()
                ))
                .with_hint("use = ANY(array) or <> ALL(array)"));
            }
        };
        let close = matching(tokens, j + 1)
            .ok_or_else(|| PgError::syntax("unbalanced parentheses after ANY or ALL"))?;
        let operand_error = || {
            PgError::unsupported(format!(
                "the left operand of {} {}(array) must be a column, parameter, literal or function call in Lakeserve",
                tokens[operator].text,
                token.text.to_ascii_uppercase()
            ))
            .with_hint("put an expression in parentheses: (a + b) = ANY(array)")
        };
        let start = operand_start(tokens, operator).ok_or_else(operand_error)?;
        if start > 0 && !ends_before_operand(&tokens[start - 1]) {
            return Err(operand_error());
        }
        memberships.insert(
            start,
            Membership {
                operator,
                open: j + 1,
                close,
                negated,
            },
        );
    }
    Ok(memberships)
}

/// The subscripts `x[i]` in `tokens`, by the index of their operand's first token: the
/// brackets that follow the operand, in order. Brackets of a type, `int[]`, of Spark's map
/// access, `m['key']`, and of `ARRAY[...]` are not subscripts.
fn array_subscripts(tokens: &[Token<'_>]) -> Result<HashMap<usize, Vec<usize>>, PgError> {
    let ddl = tokens
        .first()
        .is_some_and(|t| t.is("create") || t.is("alter"));
    let mut subscripts: HashMap<usize, Vec<usize>> = HashMap::new();
    for (j, token) in tokens.iter().enumerate() {
        if token.kind != Kind::LeftBracket || j == 0 {
            continue;
        }
        let previous = &tokens[j - 1];
        let after_operand = match previous.kind {
            Kind::RightParen | Kind::RightBracket | Kind::Param => true,
            Kind::Word | Kind::QuotedIdent | Kind::BacktickIdent => {
                !previous.is("array") && !is_keyword(previous)
            }
            _ => false,
        };
        let Some(close) = matching(tokens, j) else {
            continue;
        };
        if !after_operand || close == j + 1 {
            continue;
        }
        // The words of a type end before its brackets, `int[][3]`: after `::`, `AS`, or in DDL.
        let mut run = j;
        loop {
            if run > 0 && tokens[run - 1].kind == Kind::Word {
                run -= 1;
            } else if run > 0 && tokens[run - 1].kind == Kind::RightBracket {
                let mut depth = 0usize;
                let mut k = run - 1;
                loop {
                    match tokens[k].kind {
                        Kind::RightBracket => depth += 1,
                        Kind::LeftBracket => depth -= 1,
                        _ => {}
                    }
                    if depth == 0 || k == 0 {
                        break;
                    }
                    k -= 1;
                }
                if depth != 0 {
                    break;
                }
                run = k;
            } else {
                break;
            }
        }
        let typed = (run.max(1)..j).any(|k| {
            let mut before = k - 1;
            if tokens[before].kind == Kind::Period
                && before >= 2
                && tokens[before - 1].is("pg_catalog")
            {
                before -= 2;
            }
            map_type(&tokens[k..]).is_some_and(|(_, used, _)| k + used > j)
                && (tokens[before].kind == Kind::DoubleColon || tokens[before].is("as") || ddl)
        });
        if typed {
            continue;
        }
        let inner = &tokens[j + 1..close];
        if let [index] = inner
            && index.kind == Kind::String
        {
            continue;
        }
        let mut depth = 0i32;
        for t in inner {
            match t.kind {
                Kind::LeftParen | Kind::LeftBracket => depth += 1,
                Kind::RightParen | Kind::RightBracket => depth -= 1,
                Kind::Colon if depth == 0 => {
                    return Err(PgError::unsupported(
                        "array slices, x[a:b], are not supported by Lakeserve",
                    )
                    .with_hint("use slice(x, start, length)"));
                }
                _ => {}
            }
        }
        let start = operand_start(tokens, j).ok_or_else(|| {
            PgError::unsupported(
                "this subscripted expression is not supported by Lakeserve: put it in parentheses",
            )
        })?;
        subscripts.entry(start).or_default().push(j);
    }
    Ok(subscripts)
}

/// The index of the first token of the simple operand that ends before `end`: a column, a
/// parameter, a literal or a function call, qualified or cast.
fn operand_start(tokens: &[Token<'_>], end: usize) -> Option<usize> {
    let mut k = end.checked_sub(1)?;
    loop {
        let token = &tokens[k];
        match token.kind {
            Kind::RightParen | Kind::RightBracket => {
                let mut depth = 0i32;
                let mut open = k;
                loop {
                    match tokens[open].kind {
                        Kind::RightParen | Kind::RightBracket => depth += 1,
                        Kind::LeftParen | Kind::LeftBracket => {
                            depth -= 1;
                            if depth == 0 {
                                break;
                            }
                        }
                        _ => {}
                    }
                    open = open.checked_sub(1)?;
                }
                k = open;
                if k > 0 && tokens[k - 1].is_identifier() && !is_keyword(&tokens[k - 1]) {
                    k -= 1;
                }
            }
            Kind::Word | Kind::QuotedIdent | Kind::BacktickIdent if is_keyword(token) => {
                return None;
            }
            Kind::Word
            | Kind::QuotedIdent
            | Kind::BacktickIdent
            | Kind::Param
            | Kind::Number
            | Kind::String => {}
            _ => return None,
        }
        match k.checked_sub(1).map(|p| tokens[p].kind) {
            Some(Kind::Period) if k >= 2 => k -= 2,
            Some(Kind::DoubleColon) if k >= 2 => k -= 2,
            _ => return Some(k),
        }
    }
}

/// The index of the token that closes the parenthesis or bracket at `open` in `tokens`.
fn matching(tokens: &[Token<'_>], open: usize) -> Option<usize> {
    let mut depth = 0i32;
    for (j, token) in tokens.iter().enumerate().skip(open) {
        match token.kind {
            Kind::LeftParen | Kind::LeftBracket => depth += 1,
            Kind::RightParen | Kind::RightBracket => {
                depth -= 1;
                if depth == 0 {
                    return Some(j);
                }
            }
            _ => {}
        }
    }
    None
}

/// Rewrites one statement into Spark SQL, with `params` for its parameters and `database` for
/// the schema `public`.
pub(crate) fn translate(
    sql: &str,
    params: &dyn Params,
    database: &str,
) -> Result<Translation, PgError> {
    translate_with_literals(sql, params, database, &HashMap::new())
}

/// [`translate`], writing the string literal at each significant token index in `literals`
/// as the Spark literal given for it.
pub(crate) fn translate_with_literals(
    sql: &str,
    params: &dyn Params,
    database: &str,
    literals: &HashMap<usize, String>,
) -> Result<Translation, PgError> {
    translate_within(sql, params, database, literals, MAX_TRANSLATED_BYTES)
}

/// [`translate_with_literals`], failing if the translation would be longer than `limit` bytes.
fn translate_within(
    sql: &str,
    params: &dyn Params,
    database: &str,
    literals: &HashMap<usize, String>,
    limit: usize,
) -> Result<Translation, PgError> {
    // The significant tokens, in place: what precedes each is read from `sql` as it is written.
    let mut tokens = tokenize(sql)?;
    tokens.retain(|t| !t.is_trivia());
    let mut notices = Vec::new();
    let closes = closing_tokens(&tokens)?;
    reject_unsupported(&tokens)?;
    let ddl = DdlRewrite::of(&tokens, &mut notices)?;
    let memberships = array_memberships(&tokens)?;
    let subscripts = array_subscripts(&tokens)?;
    let text_casts = text_casts(&tokens);
    let relations = relation_positions(&tokens);
    let mut writer = Writer {
        sql,
        tokens: &tokens,
        params,
        database,
        out: String::with_capacity(sql.len() + 16),
        ddl: &ddl,
        literals,
        memberships: &memberships,
        subscripts: &subscripts,
        subscripted: None,
        text_casts: &text_casts,
        cast_to_text: None,
        closes: &closes,
        relations: &relations,
        depth: 0,
        limit,
        operand: None,
        skip_gap: false,
    };
    let explained = explain_options(&tokens)?;
    match &explained {
        Some((mode, start)) => {
            writer.out.push_str(mode);
            writer.write(*start, tokens.len(), true)?;
        }
        None => writer.write(0, tokens.len(), false)?,
    }
    Ok(Translation {
        sql: writer.out.trim().to_string(),
        notices,
    })
}

/// The `EXPLAIN` that Lakeserve gives for PostgreSQL's `EXPLAIN (option, ...)` or `EXPLAIN
/// ANALYZE VERBOSE`, with the index of the statement it explains; `None` for any other
/// statement. An option whose output Lakeserve cannot give fails.
fn explain_options(tokens: &[Token<'_>]) -> Result<Option<(&'static str, usize)>, PgError> {
    if tokens.first().is_none_or(|t| !t.is("explain")) {
        return Ok(None);
    }
    let unsupported = |what: String| {
        PgError::unsupported(format!(
            "EXPLAIN option {what} is not supported by Lakeserve"
        ))
        .with_hint("Lakeserve explains in text: EXPLAIN, EXPLAIN VERBOSE or EXPLAIN ANALYZE")
    };
    let mut analyze = false;
    let mut verbose = false;
    let start = if tokens.get(1).is_some_and(|t| t.kind == Kind::LeftParen) {
        let close = matching(tokens, 1)
            .ok_or_else(|| PgError::syntax("unbalanced parentheses after EXPLAIN"))?;
        let mut k = 2;
        while k < close {
            let name = &tokens[k];
            if !name.is_identifier() {
                return Err(PgError::syntax(format!(
                    "syntax error at or near \"{}\"",
                    name.text
                )));
            }
            let option = name.value().to_ascii_lowercase();
            let value_end = (k + 1..close)
                .find(|&v| tokens[v].kind == Kind::Comma)
                .unwrap_or(close);
            let value: Vec<String> = tokens[k + 1..value_end]
                .iter()
                .map(|t| t.value().to_ascii_lowercase())
                .collect();
            let flag = match value.as_slice() {
                [] => Some(true),
                [v] => match v.as_str() {
                    "true" | "on" | "1" | "yes" => Some(true),
                    "false" | "off" | "0" | "no" => Some(false),
                    _ => None,
                },
                _ => None,
            };
            let invalid = || {
                PgError::new(
                    crate::error::code::INVALID_PARAMETER_VALUE,
                    format!(
                        "invalid value for EXPLAIN option \"{option}\": {}",
                        value.join(" ")
                    ),
                )
            };
            match option.as_str() {
                "analyze" => analyze = flag.ok_or_else(invalid)?,
                "verbose" => verbose = flag.ok_or_else(invalid)?,
                // What these leave out or add to the text only changes how much it tells.
                "costs" | "summary" | "timing" => {
                    flag.ok_or_else(invalid)?;
                }
                "buffers" | "wal" | "settings" | "memory" | "generic_plan" => {
                    if flag.ok_or_else(invalid)? {
                        return Err(unsupported(option.to_uppercase()));
                    }
                }
                "serialize" => match value.as_slice() {
                    [v] if v == "none" => {}
                    _ => return Err(unsupported(format!("SERIALIZE {}", value.join(" ")))),
                },
                "format" => match value.as_slice() {
                    [v] if v == "text" => {}
                    [v] if matches!(v.as_str(), "json" | "xml" | "yaml") => {
                        return Err(unsupported(format!("FORMAT {}", v.to_uppercase())));
                    }
                    _ => return Err(invalid()),
                },
                _ => {
                    return Err(PgError::syntax(format!(
                        "unrecognized EXPLAIN option \"{option}\""
                    )));
                }
            }
            k = value_end + 1;
        }
        close + 1
    } else {
        // `EXPLAIN [ANALYZE] [VERBOSE] statement`.
        let mut k = 1;
        while let Some(t) = tokens.get(k) {
            if t.is("analyze") || t.is("analyse") {
                analyze = true;
            } else if t.is("verbose") {
                verbose = true;
            } else {
                break;
            }
            k += 1;
        }
        // Lakeserve's own modes, `EXPLAIN EXTENDED` and the like, pass through as written.
        if k == 1 || (k == 2 && !analyze) {
            return Ok(None);
        }
        k
    };
    Ok(Some((
        match (analyze, verbose) {
            (true, _) => "EXPLAIN ANALYZE ",
            (false, true) => "EXPLAIN VERBOSE ",
            (false, false) => "EXPLAIN ",
        },
        start,
    )))
}

/// How deeply parentheses, brackets and the rewrites within them may nest in a statement:
/// deeper nesting would exhaust the stack of what translates and parses it.
const MAX_NESTING: usize = 256;

/// The longest that a statement may be once translated, with its parameters' literals.
const MAX_TRANSLATED_BYTES: usize = 256 << 20;

fn too_long(limit: usize) -> PgError {
    PgError::new(
        "54000",
        format!("statement is too long: translated with its parameters it exceeds {limit} bytes"),
    )
}

fn too_complex() -> PgError {
    PgError::new(
        "54001",
        format!("statement is too complex: it nests more than {MAX_NESTING} levels deep"),
    )
}

/// The index of the token that closes each `(` and `[`, by the index of the token that opens
/// it, found in one pass; `usize::MAX` for other tokens and for what does not close.
fn closing_tokens(tokens: &[Token<'_>]) -> Result<Vec<usize>, PgError> {
    let mut closes = vec![usize::MAX; tokens.len()];
    let mut open = Vec::new();
    for (j, token) in tokens.iter().enumerate() {
        match token.kind {
            Kind::LeftParen | Kind::LeftBracket => {
                open.push(j);
                if open.len() > MAX_NESTING {
                    return Err(too_complex());
                }
            }
            Kind::RightParen | Kind::RightBracket => {
                if let Some(start) = open.pop() {
                    closes[start] = j;
                }
            }
            _ => {}
        }
    }
    Ok(closes)
}

/// Whether each token starts the name of a relation: after `FROM`, `JOIN`, `INTO`, `TABLE`
/// and the like, or after a comma in a `FROM` list. Only there does `public.x` name a table in
/// the schema `public`; elsewhere `public` may be a table's alias.
fn relation_positions(tokens: &[Token<'_>]) -> Vec<bool> {
    let mut relations = vec![false; tokens.len()];
    // Whether each level of parentheses is in a `FROM` list.
    let mut from = vec![false];
    for (j, token) in tokens.iter().enumerate() {
        if let Some(previous) = j.checked_sub(1).map(|p| &tokens[p]) {
            let in_from = from.last().copied().unwrap_or(false);
            relations[j] = (previous.kind == Kind::Comma && in_from)
                || [
                    "from",
                    "join",
                    "into",
                    "update",
                    "table",
                    "only",
                    "view",
                    "exists",
                    "truncate",
                    "describe",
                    "desc",
                    "references",
                    "using",
                ]
                .iter()
                .any(|w| previous.is(w));
        }
        match token.kind {
            Kind::LeftParen | Kind::LeftBracket => from.push(false),
            Kind::RightParen | Kind::RightBracket => {
                if from.len() > 1 {
                    from.pop();
                }
            }
            Kind::Word => {
                let lower = token.text.to_ascii_lowercase();
                let clause = match lower.as_str() {
                    "from" => Some(true),
                    "where" | "group" | "having" | "order" | "limit" | "offset" | "union"
                    | "intersect" | "except" | "window" | "on" | "set" | "values" | "select"
                    | "returning" | "qualify" | "using" | "when" => Some(false),
                    _ => None,
                };
                if let (Some(clause), Some(level)) = (clause, from.last_mut()) {
                    *level = clause;
                }
            }
            _ => {}
        }
    }
    relations
}

/// Whether the token before the left operand of `x = ANY(array)` ends what precedes it, so
/// that the operand is the comparison's whole left side: no operator binds it more tightly.
fn ends_before_operand(token: &Token<'_>) -> bool {
    matches!(
        token.kind,
        Kind::LeftParen | Kind::LeftBracket | Kind::Comma
    ) || [
        "where",
        "and",
        "or",
        "not",
        "when",
        "then",
        "else",
        "select",
        "on",
        "having",
        "case",
        "by",
        "distinct",
        "returning",
    ]
    .iter()
    .any(|w| token.is(w))
}

/// Fails for what Lakeserve has no equivalent of, naming it.
fn reject_unsupported(tokens: &[Token<'_>]) -> Result<(), PgError> {
    let first = tokens
        .first()
        .map(|t| t.text.to_ascii_lowercase())
        .unwrap_or_default();
    let unsupported = |what: &str| -> PgError {
        PgError::unsupported(format!("{what} is not supported by Lakeserve"))
    };
    let unsupported_plural = |what: &str| -> PgError {
        PgError::unsupported(format!("{what} are not supported by Lakeserve"))
    };
    match first.as_str() {
        "listen" | "unlisten" | "notify" => {
            return Err(unsupported("LISTEN/NOTIFY"));
        }
        "lock" => return Err(unsupported("LOCK TABLE")),
        "copy" => {
            return Err(unsupported("COPY").with_hint(
                "insert rows with INSERT ... VALUES, or read files with SELECT * FROM 'path/*.parquet'",
            ));
        }
        "vacuum" | "cluster" | "reindex" | "checkpoint" => {
            return Err(unsupported(&first.to_uppercase()));
        }
        "grant" | "revoke" => return Err(unsupported("GRANT and REVOKE")),
        "do" => return Err(unsupported("DO blocks (PL/pgSQL)")),
        "prepare" | "execute" => {
            return Err(unsupported("SQL-level PREPARE and EXECUTE")
                .with_hint("use the extended query protocol, as drivers do"));
        }
        "declare" | "fetch" | "move" => return Err(unsupported_plural("cursors")),
        // Lakeserve comments on tables and their columns itself.
        "comment"
            if tokens.get(1).is_some_and(|t| t.is("on"))
                && !tokens
                    .get(2)
                    .is_some_and(|t| t.is("table") || t.is("column")) =>
        {
            return Err(unsupported(&format!(
                "COMMENT ON {}",
                tokens.get(2).map_or("", |t| t.text).to_uppercase()
            ))
            .with_hint("Lakeserve comments on tables and columns"));
        }
        "create" | "alter" | "drop" => {
            let object = tokens
                .iter()
                .skip(1)
                .find(|t| {
                    !(t.is("or")
                        || t.is("replace")
                        || t.is("unique")
                        || t.is("constraint")
                        || t.is("if")
                        || t.is("not")
                        || t.is("exists")
                        || t.is("concurrently")
                        || t.is("local")
                        || t.is("global"))
                })
                .map(|t| t.text.to_ascii_lowercase())
                .unwrap_or_default();
            match object.as_str() {
                "index"
                    if first == "create"
                        && tokens.get(1).is_some_and(|t| t.is("index"))
                        && !tokens.get(2).is_some_and(|t| t.is("concurrently")) => {}
                "index" if first == "drop" && tokens.iter().any(|t| t.is("on")) => {}
                "index" => {
                    return Err(unsupported("this index operation").with_hint(
                        "use CREATE INDEX name ON table USING text (column) or DROP INDEX name ON table",
                    ));
                }
                "trigger" | "event" => return Err(unsupported_plural("triggers")),
                "sequence" => return Err(unsupported_plural("sequences")),
                "extension" => return Err(unsupported_plural("extensions")),
                "type" | "domain" => return Err(unsupported_plural("user-defined types")),
                "role" | "user" | "group" => return Err(unsupported_plural("roles")),
                "procedure" => return Err(unsupported_plural("procedures")),
                "rule" | "policy" | "publication" | "subscription" | "server" | "tablespace" => {
                    return Err(unsupported(&format!(
                        "{} {}",
                        first.to_uppercase(),
                        object.to_uppercase()
                    )));
                }
                "language" => return Err(unsupported_plural("procedural languages")),
                "temp" | "temporary"
                    if first == "create" && tokens.iter().any(|t| t.is("table")) =>
                {
                    return Err(unsupported_plural("temporary tables").with_hint(
                        "use CREATE TEMPORARY VIEW ... AS SELECT for session-scoped data",
                    ));
                }
                _ => {}
            }
            if first == "create"
                && tokens.iter().any(|t| t.is("function"))
                && tokens.iter().any(|t| t.is("language") || t.is("returns"))
            {
                return Err(unsupported_plural("functions in PL/pgSQL or SQL"));
            }
        }
        _ => {}
    }
    let mut depth = 0;
    for (j, token) in tokens.iter().enumerate() {
        match token.kind {
            Kind::LeftParen => depth += 1,
            Kind::RightParen => depth -= 1,
            _ => {}
        }
        // `AS returning` names a column; anywhere else the keyword is the clause.
        if token.is("returning")
            && !(j > 0 && tokens[j - 1].is("as"))
            && matches!(
                first.as_str(),
                "insert" | "update" | "delete" | "merge" | "with"
            )
        {
            return Err(unsupported("RETURNING").with_hint(
                "Lakeserve does not return the rows a write changes: query them after it",
            ));
        }
        if token.is("on") && tokens.get(j + 1).is_some_and(|t| t.is("conflict")) {
            return Err(unsupported("INSERT ... ON CONFLICT")
                .with_hint("use MERGE INTO to update or insert"));
        }
        if depth == 0
            && token.is("for")
            && tokens
                .get(j + 1)
                .is_some_and(|t| t.is("update") || t.is("share") || t.is("no") || t.is("key"))
            && matches!(first.as_str(), "select" | "with")
        {
            return Err(unsupported("row locks (SELECT ... FOR UPDATE)")
                .with_hint("Iceberg writes commit with optimistic concurrency instead"));
        }
    }
    Ok(())
}

/// The rewrite of a `CREATE TABLE` column list or of `ALTER TABLE` columns: tokens to drop and
/// types to replace, by token index.
#[derive(Default)]
struct DdlRewrite {
    /// Tokens left out, by index.
    dropped: Vec<bool>,
    /// The Spark type that replaces the type starting at an index, and the tokens it spans.
    types: Vec<Option<(String, usize)>>,
    /// Text added after a token, by index.
    after: Vec<Option<String>>,
}

impl DdlRewrite {
    fn of(tokens: &[Token<'_>], notices: &mut Vec<PgError>) -> Result<Self, PgError> {
        let mut rewrite = Self::default();
        let is_create_table = tokens.first().is_some_and(|t| t.is("create"))
            && tokens.iter().take(4).any(|t| t.is("table"));
        let is_alter_table = tokens.first().is_some_and(|t| t.is("alter"))
            && tokens.get(1).is_some_and(|t| t.is("table"));
        // Only DDL is rewritten, and only it pays for the rewrite's tables.
        if is_create_table || is_alter_table {
            rewrite.dropped = vec![false; tokens.len()];
            rewrite.types = vec![None; tokens.len()];
            rewrite.after = vec![None; tokens.len()];
        }
        if is_create_table {
            if let Some(unlogged) = tokens.iter().take(3).position(|t| t.is("unlogged")) {
                rewrite.dropped[unlogged] = true;
            }
            let name_end = tokens
                .iter()
                .position(|t| t.is("table"))
                .map_or(0, |i| i + 1);
            let mut j = name_end;
            if tokens.get(j).is_some_and(|t| t.is("if")) {
                j += 3;
            }
            // The table's name, possibly qualified.
            j += 1;
            while tokens.get(j).is_some_and(|t| t.kind == Kind::Period) {
                j += 2;
            }
            if tokens.get(j).is_some_and(|t| t.kind == Kind::LeftParen) {
                let close = matching(tokens, j)
                    .ok_or_else(|| PgError::syntax("unbalanced parentheses in CREATE TABLE"))?;
                rewrite.columns(tokens, j + 1, close, notices)?;
                rewrite.table_options(tokens, close + 1)?;
            }
        }
        if is_alter_table {
            for j in 0..tokens.len() {
                if tokens[j].is("add") {
                    let mut k = j + 1;
                    if tokens.get(k).is_some_and(|t| t.is("column")) {
                        k += 1;
                    }
                    if tokens.get(k).is_some_and(|t| t.is("if")) {
                        k += 3;
                    }
                    if tokens.get(k).is_some_and(|t| {
                        t.is("constraint")
                            || t.is("primary")
                            || t.is("unique")
                            || t.is("foreign")
                            || t.is("check")
                    }) {
                        return Err(PgError::unsupported(
                            "table constraints are not supported by Lakeserve",
                        ));
                    }
                    if tokens.get(k).is_some_and(Token::is_identifier) {
                        let end = column_end(tokens, k, tokens.len());
                        rewrite.column(tokens, k, end, false, notices)?;
                    }
                } else if tokens[j].is("type")
                    && j >= 2
                    && let Some((spark, used, _)) = map_type_checked(&tokens[j + 1..])?
                {
                    rewrite.types[j + 1] = Some((spark, used));
                }
            }
        }
        Ok(rewrite)
    }

    /// Rewrites the column list between `start` and `end`.
    fn columns(
        &mut self,
        tokens: &[Token<'_>],
        start: usize,
        end: usize,
        notices: &mut Vec<PgError>,
    ) -> Result<(), PgError> {
        let mut elements = Vec::new();
        let mut element = start;
        while element < end {
            let element_end = column_end(tokens, element, end);
            if element_end == element {
                return Err(PgError::syntax(format!(
                    "syntax error at or near \"{}\"",
                    tokens[element].text
                )));
            }
            elements.push((element, element_end));
            element = element_end + 1;
        }
        if end > start && tokens[end - 1].kind == Kind::Comma {
            return Err(PgError::syntax("syntax error at or near \")\""));
        }
        // The columns of a table's `PRIMARY KEY (a, b)`, which are NOT NULL.
        let mut key_columns = Vec::new();
        for &(element, element_end) in &elements {
            let mut k = element;
            if tokens[k].is("constraint") {
                k += 2;
            }
            if k + 2 < element_end
                && tokens[k].is("primary")
                && tokens[k + 1].is("key")
                && tokens[k + 2].kind == Kind::LeftParen
            {
                let close = matching(tokens, k + 2).unwrap_or(element_end);
                key_columns.extend(
                    tokens[k + 3..close]
                        .iter()
                        .filter(|t| t.is_identifier())
                        .map(|t| t.value().into_owned()),
                );
            }
        }
        for (element, element_end) in elements {
            let first = &tokens[element];
            if first.is("constraint")
                || first.is("primary")
                || first.is("unique")
                || first.is("foreign")
                || first.is("check")
                || first.is("exclude")
            {
                notices.push(PgError::notice(format!(
                    "Lakeserve does not enforce table constraints: dropped {}",
                    tokens[element..element_end]
                        .iter()
                        .map(|t| t.text)
                        .collect::<Vec<_>>()
                        .join(" ")
                )));
                for d in element..element_end {
                    self.dropped[d] = true;
                }
                // Drop the comma before it, or else after it.
                if element > start {
                    self.dropped[element - 1] = true;
                } else if element_end < end {
                    self.dropped[element_end] = true;
                }
            } else if first.is("like") {
                return Err(PgError::unsupported(
                    "CREATE TABLE ... (LIKE ...) is not supported by Lakeserve",
                ));
            } else {
                let key = key_columns.contains(&first.value().into_owned());
                self.column(tokens, element, element_end, key, notices)?;
            }
        }
        Ok(())
    }

    /// Appends `text` after the token at `j`.
    fn append_after(&mut self, j: usize, text: &str) {
        match &mut self.after[j] {
            Some(after) => after.push_str(text),
            slot => *slot = Some(text.to_string()),
        }
    }

    /// Rewrites a column's definition, from its name at `start` to `end`; `key` if the table's
    /// primary key holds it, which makes it NOT NULL.
    fn column(
        &mut self,
        tokens: &[Token<'_>],
        start: usize,
        end: usize,
        key: bool,
        notices: &mut Vec<PgError>,
    ) -> Result<(), PgError> {
        if start >= end || !tokens[start].is_identifier() {
            return Err(PgError::syntax(format!(
                "syntax error at or near \"{}\"",
                tokens.get(start).map_or("", |t| t.text)
            )));
        }
        let name = tokens[start].value().into_owned();
        let type_start = start + 1;
        let mut j = type_start;
        let mut not_null = false;
        if let Some((spark, used, _)) = map_type_checked(&tokens[type_start..end])? {
            let serial = tokens[type_start..type_start + used]
                .iter()
                .any(|t| t.kind == Kind::Word && t.text.to_ascii_lowercase().contains("serial"));
            if serial {
                notices.push(PgError::notice(format!(
                    "Lakeserve has no sequences: column \"{name}\" is a plain {spark}, and inserts must give its values"
                )));
                self.after[type_start + used - 1] = Some(" NOT NULL".into());
                not_null = true;
            }
            self.types[type_start] = Some((spark, used));
            j += used;
        } else {
            // A Spark type, possibly with `<...>` and `(...)`, passes through.
            j = spark_type_end(tokens, type_start, end);
        }
        let type_end = j;
        // What a clause drops never reaches past the column's definition.
        let drop = |rewrite: &mut Self, from: usize, to: usize| {
            for d in from..to.min(end) {
                rewrite.dropped[d] = true;
            }
        };
        let needs = |j: usize, what: &str| -> Result<(), PgError> {
            if j < end {
                Ok(())
            } else {
                Err(PgError::syntax(format!(
                    "syntax error: {what} needs more in the definition of column \"{name}\""
                )))
            }
        };
        while j < end {
            let t = &tokens[j];
            if t.is("not") && tokens.get(j + 1).is_some_and(|t| t.is("null")) {
                if not_null {
                    drop(self, j, j + 2);
                }
                not_null = true;
                j += 2;
            } else if t.is("null") {
                drop(self, j, j + 1);
                j += 1;
            } else if t.is("constraint") {
                needs(j + 1, "CONSTRAINT")?;
                drop(self, j, j + 2);
                j += 2;
            } else if t.is("primary") && tokens.get(j + 1).is_some_and(|t| t.is("key")) {
                notices.push(PgError::notice(format!(
                    "Lakeserve does not enforce keys: column \"{name}\" is NOT NULL but not unique"
                )));
                drop(self, j, j + 2);
                if !not_null {
                    self.after[j + 1] = Some(" NOT NULL".into());
                    not_null = true;
                }
                j += 2;
            } else if t.is("unique") {
                notices.push(PgError::notice(format!(
                    "Lakeserve does not enforce uniqueness: dropped UNIQUE on column \"{name}\""
                )));
                drop(self, j, j + 1);
                j += 1;
            } else if t.is("references") {
                let mut k = j + 2;
                while tokens.get(k).is_some_and(|t| t.kind == Kind::Period) {
                    k += 2;
                }
                if tokens.get(k).is_some_and(|t| t.kind == Kind::LeftParen) {
                    k = matching(tokens, k).map_or(end, |c| c + 1);
                }
                k = k.min(end);
                while k < end
                    && (tokens[k].is("on")
                        || tokens[k].is("delete")
                        || tokens[k].is("update")
                        || tokens[k].is("cascade")
                        || tokens[k].is("restrict")
                        || tokens[k].is("set")
                        || tokens[k].is("null")
                        || tokens[k].is("default")
                        || tokens[k].is("no")
                        || tokens[k].is("action")
                        || tokens[k].is("match")
                        || tokens[k].is("full")
                        || tokens[k].is("simple")
                        || tokens[k].is("partial")
                        || tokens[k].is("deferrable")
                        || tokens[k].is("initially")
                        || tokens[k].is("deferred")
                        || tokens[k].is("immediate"))
                {
                    k += 1;
                }
                notices.push(PgError::notice(format!(
                    "Lakeserve does not enforce foreign keys: dropped REFERENCES on column \"{name}\""
                )));
                drop(self, j, k);
                j = k;
            } else if t.is("check") {
                if tokens.get(j + 1).is_none_or(|t| t.kind != Kind::LeftParen) || j + 1 >= end {
                    return Err(PgError::syntax("CHECK needs a condition in parentheses"));
                }
                let k = matching(tokens, j + 1).map_or(end, |c| (c + 1).min(end));
                notices.push(PgError::notice(format!(
                    "Lakeserve does not enforce check constraints: dropped CHECK on column \"{name}\""
                )));
                drop(self, j, k);
                j = k;
            } else if t.is("collate") {
                needs(j + 1, "COLLATE")?;
                drop(self, j, j + 2);
                j += 2;
            } else if t.is("generated") && tokens[j..end].iter().any(|t| t.is("identity")) {
                let mut k = tokens[j..end]
                    .iter()
                    .position(|t| t.is("identity"))
                    .map_or(end, |p| j + p + 1);
                if tokens.get(k).is_some_and(|t| t.kind == Kind::LeftParen) {
                    k = matching(tokens, k).map_or(end, |c| c + 1);
                }
                notices.push(PgError::notice(format!(
                    "Lakeserve has no identity columns: inserts must give the values of column \"{name}\""
                )));
                drop(self, j, k);
                j = k;
            } else if t.is("default") {
                let k = default_end(tokens, j + 1, end);
                // `DEFAULT NULL` is a column's default without one.
                if k == j + 2 && tokens[j + 1].is("null") {
                    drop(self, j, k);
                }
                j = k;
            } else {
                j += 1;
            }
        }
        if key && !not_null && type_end > type_start {
            self.append_after(type_end - 1, " NOT NULL");
        }
        Ok(())
    }

    /// Fails for PostgreSQL's table options after the column list, which Spark's clauses do not
    /// replace.
    fn table_options(&mut self, tokens: &[Token<'_>], start: usize) -> Result<(), PgError> {
        let Some(token) = tokens.get(start) else {
            return Ok(());
        };
        if token.is("inherits")
            || token.is("tablespace")
            || (token.is("on") && tokens.get(start + 1).is_some_and(|t| t.is("commit")))
            || (token.is("partition") && tokens.get(start + 1).is_some_and(|t| t.is("by")))
            || (token.is("with")
                && tokens
                    .get(start + 1)
                    .is_some_and(|t| t.kind == Kind::LeftParen))
        {
            return Err(PgError::unsupported(format!(
                "the table option {} is not supported by Lakeserve",
                token.text.to_uppercase()
            ))
            .with_hint(
                "Lakeserve takes Spark's clauses: PARTITIONED BY, TBLPROPERTIES, LOCATION",
            ));
        }
        Ok(())
    }
}

/// Whether the operator `token` opens Spark's `<...>` of a type: it follows `ARRAY`, `MAP` or
/// `STRUCT`, or is in such brackets already.
fn opens_type_bracket(tokens: &[Token<'_>], j: usize, angle: i32) -> bool {
    tokens[j].kind == Kind::Operator
        && tokens[j].text.starts_with('<')
        && (angle > 0
            || (j > 0
                && (tokens[j - 1].is("array")
                    || tokens[j - 1].is("map")
                    || tokens[j - 1].is("struct"))))
}

/// Where the element of a list that starts at `start` ends: at the next comma outside
/// parentheses, brackets and the `<...>` of a Spark type, or at `end`. A comparison's `<` and
/// `>` are not brackets.
fn column_end(tokens: &[Token<'_>], start: usize, end: usize) -> usize {
    let mut depth = 0i32;
    let mut angle = 0i32;
    for j in start..end.min(tokens.len()) {
        let token = &tokens[j];
        match token.kind {
            Kind::LeftParen | Kind::LeftBracket => depth += 1,
            Kind::RightParen | Kind::RightBracket => depth -= 1,
            Kind::Operator if opens_type_bracket(tokens, j, angle) => {
                angle += token.text.matches('<').count() as i32;
                angle -= token.text.matches('>').count() as i32;
            }
            Kind::Operator if angle > 0 => {
                angle -= token.text.matches('>').count() as i32;
                angle += token.text.matches('<').count() as i32;
            }
            Kind::Comma if depth == 0 && angle <= 0 => return j,
            _ => {}
        }
    }
    end
}

/// Where a Spark type that starts at `start` ends: its name, its `<...>` and its `(...)`.
fn spark_type_end(tokens: &[Token<'_>], start: usize, end: usize) -> usize {
    let mut j = start + 1;
    if j < end && opens_type_bracket(tokens, j, 0) {
        let mut angle = 0i32;
        while j < end {
            let t = &tokens[j];
            if t.kind == Kind::Operator {
                angle += t.text.matches('<').count() as i32;
                angle -= t.text.matches('>').count() as i32;
            }
            j += 1;
            if angle <= 0 {
                break;
            }
        }
    }
    if j < end && tokens[j].kind == Kind::LeftParen {
        j = matching(tokens, j).map_or(end, |c| c + 1);
    }
    j.min(end)
}

/// Where the expression of a column's `DEFAULT` that starts at `start` ends: at the next
/// constraint outside parentheses. It holds at least one token, so `DEFAULT NULL` is a value.
fn default_end(tokens: &[Token<'_>], start: usize, end: usize) -> usize {
    let mut depth = 0i32;
    let mut j = start;
    while j < end {
        let t = &tokens[j];
        match t.kind {
            Kind::LeftParen | Kind::LeftBracket => depth += 1,
            Kind::RightParen | Kind::RightBracket => depth -= 1,
            _ => {}
        }
        let after_operand = j > start
            && !matches!(
                tokens[j - 1].kind,
                Kind::Operator | Kind::LeftParen | Kind::Comma | Kind::DoubleColon
            );
        if depth == 0
            && after_operand
            && ((t.is("not") && tokens.get(j + 1).is_some_and(|n| n.is("null")))
                || t.is("null")
                || t.is("primary")
                || t.is("unique")
                || t.is("references")
                || t.is("check")
                || t.is("constraint")
                || t.is("collate")
                || t.is("generated")
                || t.is("default")
                || t.is("comment"))
        {
            break;
        }
        j += 1;
    }
    j
}

/// Appends the space between two tokens, with each comment as a space, since PostgreSQL's
/// comments nest and Spark's do not.
fn push_gap(out: &mut String, gap: &str) {
    if !gap.contains(['-', '/']) {
        out.push_str(gap);
        return;
    }
    for token in tokenize(gap).unwrap_or_default() {
        match token.kind {
            Kind::Comment => out.push(' '),
            _ => out.push_str(token.text),
        }
    }
}

struct Writer<'a, 'b> {
    sql: &'a str,
    tokens: &'b [Token<'a>],
    params: &'b dyn Params,
    database: &'b str,
    out: String,
    ddl: &'b DdlRewrite,
    /// The Spark literals that replace string literals, by token index.
    literals: &'b HashMap<usize, String>,
    /// The `x = ANY(array)` comparisons, by the index of their first token.
    memberships: &'b HashMap<usize, Membership>,
    /// The subscripts `x[i]` of arrays, by the index of their operand's first token: the
    /// brackets that follow it.
    subscripts: &'b HashMap<usize, Vec<usize>>,
    /// The first token of the subscripted operand being written, which is written as itself.
    subscripted: Option<usize>,
    /// The casts `x::text` that write PostgreSQL's text, by the index of their operand's first
    /// token: the index of their `::` and of the token after their type.
    text_casts: &'b HashMap<usize, (usize, usize)>,
    /// The first token of the operand of the cast to text being written, which is written as
    /// itself.
    cast_to_text: Option<usize>,
    /// The token that closes each `(` and `[`, by index.
    closes: &'b [usize],
    /// Whether each token starts the name of a relation.
    relations: &'b [bool],
    /// How deeply the writer has recursed.
    depth: usize,
    /// The longest the translation may be.
    limit: usize,
    /// The first token of the left operand of the membership being written, which is written
    /// as itself.
    operand: Option<usize>,
    /// Whether the next token is written without the space before it.
    skip_gap: bool,
}

impl<'a, 'b> Writer<'a, 'b> {
    /// Writes `text` in place of the token at `j`, after the space before it, and a space of
    /// its own if it would otherwise run into the word before it.
    fn emit(&mut self, j: usize, text: &str) {
        let skip = std::mem::take(&mut self.skip_gap);
        if !skip && let Some(token) = self.tokens.get(j) {
            let start = j
                .checked_sub(1)
                .map_or(0, |p| self.tokens[p].start + self.tokens[p].text.len());
            push_gap(&mut self.out, &self.sql[start..token.start]);
        }
        let joins = |c: char| c.is_alphanumeric() || c == '_';
        if self.out.ends_with(joins)
            && text.starts_with(|c: char| joins(c) || c == '\'' || c == '`')
        {
            self.out.push(' ');
        }
        self.out.push_str(text);
    }

    /// The translation of the tokens from `start` to `end`, without the space before them,
    /// as it would be written in place.
    fn render(&mut self, start: usize, end: usize) -> Result<String, PgError> {
        let at = self.out.len();
        self.write(start, end, true)?;
        let rendered = self.out.split_off(at);
        Ok(rendered.trim_start().to_string())
    }

    /// Whether the tokens from `start` to `end` are `ARRAY[...]` of at least one element.
    fn non_empty_array(&self, start: usize, end: usize) -> bool {
        end > start + 3
            && self.tokens[start].is("array")
            && self.tokens[start + 1].kind == Kind::LeftBracket
            && self.closes.get(start + 1) == Some(&(end - 1))
    }

    /// The token that closes the `(` or `[` at `open`.
    fn close_of(&self, open: usize) -> Result<usize, PgError> {
        self.closes
            .get(open)
            .copied()
            .filter(|&close| close != usize::MAX)
            .ok_or_else(|| PgError::syntax("unbalanced parentheses or brackets"))
    }

    fn token(&self, j: usize) -> Option<&'b Token<'a>> {
        self.tokens.get(j)
    }

    /// Writes the tokens from `start` to `end`, without the space before the first if `trim`.
    fn write(&mut self, start: usize, end: usize, trim: bool) -> Result<(), PgError> {
        if self.depth >= MAX_NESTING {
            return Err(too_complex());
        }
        self.depth += 1;
        let written = self.write_tokens(start, end, trim);
        self.depth -= 1;
        written
    }

    fn write_tokens(&mut self, start: usize, end: usize, trim: bool) -> Result<(), PgError> {
        self.skip_gap = trim;
        let mut j = start;
        while j < end {
            if self.operand != Some(j)
                && let Some(membership) = self.memberships.get(&j)
            {
                let membership = membership.clone();
                let array = self.render(membership.open + 1, membership.close)?;
                let outer = self.operand.replace(j);
                let operand = self.render(j, membership.operator)?;
                self.operand = outer;
                let not = if membership.negated { "NOT " } else { "" };
                // An empty array holds nothing, not even an unknown value: `NULL = ANY('{}')` is
                // false and `NULL <> ALL('{}')` true, where `array_contains` is NULL.
                let written = if self.non_empty_array(membership.open + 1, membership.close) {
                    self.fits(array.len() + operand.len() + 24)?;
                    format!("{not}array_contains({array}, {operand})")
                } else {
                    let empty = if membership.negated { "true" } else { "false" };
                    self.with_operand(
                        &array,
                        (membership.open + 1, membership.close),
                        |_, array| {
                            format!(
                                "(CASE WHEN size({array}) = 0 THEN {empty} ELSE {not}array_contains({array}, {operand}) END)"
                            )
                        },
                    )?
                };
                self.emit(j, &written);
                j = membership.close + 1;
                continue;
            }
            if self.cast_to_text != Some(j)
                && let Some(&(colon, end)) = self.text_casts.get(&j)
            {
                let outer = self.cast_to_text.replace(j);
                let x = self.render(j, colon)?;
                self.cast_to_text = outer;
                let text = self.text_of(&x, (j, colon))?;
                self.emit(j, &text);
                j = end;
                continue;
            }
            if self.subscripted != Some(j)
                && let Some(brackets) = self.subscripts.get(&j)
            {
                // PostgreSQL's arrays count from 1, and an index out of bounds is NULL.
                let brackets = brackets.clone();
                let start = j;
                let outer = self.subscripted.replace(j);
                let mut element = self.render(j, brackets[0])?;
                self.subscripted = outer;
                for (n, &open) in brackets.iter().enumerate() {
                    let close = self.close_of(open)?;
                    let index = self.render(open + 1, close)?;
                    let positive = self.tokens[open + 1..close].len() == 1
                        && self.tokens[open + 1].kind == Kind::Number
                        && self.tokens[open + 1]
                            .text
                            .parse::<u32>()
                            .is_ok_and(|i| i >= 1);
                    element = if positive {
                        self.fits(element.len() + index.len() + 20)?;
                        format!("try_element_at({element}, {index})")
                    } else {
                        self.with_operand(&index, (open + 1, close), |_, index| {
                            format!(
                                "(CASE WHEN ({index}) >= 1 THEN try_element_at({element}, {index}) END)"
                            )
                        })?
                    };
                    if n + 1 == brackets.len() {
                        j = close + 1;
                    }
                }
                self.emit(start, &element);
                continue;
            }
            if self.ddl.dropped.get(j).copied().unwrap_or(false) {
                if let Some(Some(after)) = self.ddl.after.get(j) {
                    let after = after.clone();
                    self.out.push_str(&after);
                }
                j += 1;
                continue;
            }
            if let Some(Some((spark, used))) = self.ddl.types.get(j) {
                let spark = spark.clone();
                let used = *used;
                self.emit(j, &spark);
                j += used;
            } else {
                j = self.write_token(j)?;
            }
            if self.out.len() > self.limit {
                return Err(too_long(self.limit));
            }
            if let Some(Some(after)) = self.ddl.after.get(j - 1) {
                let after = after.clone();
                self.out.push_str(&after);
            }
        }
        Ok(())
    }

    /// Writes the token at `j`, or what replaces it and the tokens after it; returns the index
    /// of the next token to write.
    fn write_token(&mut self, j: usize) -> Result<usize, PgError> {
        let token = self.tokens[j].clone();
        let next = self.token(j + 1).cloned();
        let previous_is_period = j > 0 && self.tokens[j - 1].kind == Kind::Period;
        match token.kind {
            Kind::QuotedIdent | Kind::Word
                if !previous_is_period
                    && token.value() == "public"
                    && next.as_ref().is_some_and(|t| t.kind == Kind::Period)
                    && (self.relations.get(j).copied().unwrap_or(false)
                        || (self.token(j + 2).is_some_and(Token::is_identifier)
                            && self.token(j + 3).is_some_and(|t| t.kind == Kind::Period)
                            && self.token(j + 4).is_some_and(Token::is_identifier))) =>
            {
                let database = quote_identifier(self.database);
                self.emit(j, &database);
            }
            Kind::Word
                if !previous_is_period
                    && token.is("pg_catalog")
                    && next.as_ref().is_some_and(|t| t.kind == Kind::Period) =>
            {
                // `pg_catalog.lower(x)` is `lower(x)`.
                self.emit(j, "");
                return Ok(j + 2);
            }
            Kind::Word
                if j > 0
                    && self.tokens[j - 1].is("as")
                    && !next.as_ref().is_some_and(|t| t.kind == Kind::Period) =>
            {
                // An alias without quotes folds to lower case, as PostgreSQL names the column.
                let alias = token.text.to_lowercase();
                self.emit(j, &alias);
            }
            Kind::Word
                if token.is("cast") && next.as_ref().is_some_and(|t| t.kind == Kind::LeftParen) =>
            {
                if let Some(next) = self.write_cast(j)? {
                    return Ok(next);
                }
                self.emit(j, token.text);
            }
            Kind::Number | Kind::Word
                if let Some((text, factor, end)) = self.scaled_interval(j) =>
            {
                // An interval times an integer, as Tableau writes `2 * INTERVAL '1 MONTH'`.
                let literal = crate::types::scaled_interval_literal(&text, factor)?;
                self.emit(j, &format!("CAST({literal} AS INTERVAL)"));
                return Ok(end);
            }
            Kind::Word
                if !previous_is_period
                    && !(j > 0 && self.tokens[j - 1].is("as"))
                    && let Some((_, used, _)) = map_type(&self.tokens[j..])
                    && self.token(j + used).is_some_and(|t| t.kind == Kind::String)
                    && !(token.is("interval") && self.interval_fields(j + used + 1)) =>
            {
                // `type 'text'`: the value PostgreSQL reads from the text, which for an interval
                // keeps its months, days and time apart.
                return self.write_typed_literal(j, used);
            }
            Kind::QuotedIdent => {
                let quoted = quote_identifier(&token.value());
                self.emit(j, &quoted);
            }
            Kind::String => {
                if let Some(literal) = self.literals.get(&j) {
                    let literal = literal.clone();
                    self.emit(j, &literal);
                } else if next.as_ref().is_some_and(|t| t.kind == Kind::DoubleColon)
                    && let Some((_, used, oid)) = map_type_checked(&self.tokens[j + 2..])?
                    && let Some(literal) = typed_literal(oid, &token.value())?
                {
                    // `'text'::type`: the value PostgreSQL reads from the text, which a bare
                    // `numeric` keeps whole.
                    self.emit(j, &literal);
                    if bare_numeric(&self.tokens[j + 2..]) {
                        return Ok(j + 2 + used);
                    }
                } else {
                    self.emit(j, &spark_string(&token.value()));
                }
            }
            Kind::Number
                if next.as_ref().is_some_and(|t| t.kind == Kind::DoubleColon)
                    && bare_numeric(&self.tokens[j + 2..])
                    && let Some(decimal) = number_decimal(token.text)? =>
            {
                self.emit(j, &decimal);
                let used = map_type(&self.tokens[j + 2..]).map_or(1, |(_, used, _)| used);
                return Ok(j + 2 + used);
            }
            Kind::BitString => {
                if token.text.starts_with(['X', 'x']) {
                    self.emit(j, token.text);
                } else {
                    return Err(PgError::unsupported(
                        "bit strings are not supported by Lakeserve",
                    ));
                }
            }
            Kind::Param => {
                let n = token.param().unwrap_or(0);
                let literal = self.params.literal(n)?;
                if self.out.len() + literal.len() > self.limit {
                    return Err(too_long(self.limit));
                }
                self.emit(j, &literal);
                // A bound numeric keeps its digits under a bare `::numeric`.
                if next.as_ref().is_some_and(|t| t.kind == Kind::DoubleColon)
                    && bare_numeric(&self.tokens[j + 2..])
                    && is_decimal_literal(&literal)
                {
                    let used = map_type(&self.tokens[j + 2..]).map_or(1, |(_, used, _)| used);
                    return Ok(j + 2 + used);
                }
            }
            Kind::DoubleColon => {
                self.emit(j, "::");
                if let Some((spark, used, _)) = map_type_checked(&self.tokens[j + 1..])? {
                    self.out.push_str(&spark);
                    return Ok(j + 1 + used);
                }
            }
            Kind::Operator if matches!(token.text, "~" | "~*" | "!~" | "!~*") => {
                let negated = token.text.starts_with('!');
                let insensitive = token.text.ends_with('*');
                self.emit(j, if negated { "NOT RLIKE" } else { "RLIKE" });
                if insensitive {
                    match next.as_ref().map(|t| t.kind) {
                        Some(Kind::String) => {
                            let pattern = format!(
                                "(?i){}",
                                next.as_ref().map(|t| t.value()).unwrap_or_default()
                            );
                            self.emit(j + 1, &spark_string(&pattern));
                            return Ok(j + 2);
                        }
                        Some(Kind::Param) => {
                            let n = next.as_ref().and_then(Token::param).unwrap_or(0);
                            let literal = self.params.literal(n)?;
                            self.emit(j + 1, &format!("concat('(?i)', {literal})"));
                            return Ok(j + 2);
                        }
                        _ => {
                            return Err(PgError::unsupported(
                                "~* and !~* take a string or a parameter as their pattern in Lakeserve",
                            ));
                        }
                    }
                }
            }
            Kind::Word
                if (token.is("extract")
                    && next.as_ref().is_some_and(|t| t.kind == Kind::LeftParen)
                    && self.token(j + 2).is_some_and(|t| t.is("epoch"))
                    && self.token(j + 3).is_some_and(|t| t.is("from")))
                    || (token.is("date_part")
                        && next.as_ref().is_some_and(|t| t.kind == Kind::LeftParen)
                        && self.token(j + 2).is_some_and(|t| {
                            t.kind == Kind::String && t.value().eq_ignore_ascii_case("epoch")
                        })
                        && self.token(j + 3).is_some_and(|t| t.kind == Kind::Comma)) =>
            {
                let close = self.close_of(j + 1)?;
                let epoch = if self.is_interval(j + 4, close) {
                    // PostgreSQL counts a year of an interval as 365.25 days and a month as 30,
                    // which Lakeserve's intervals do not tell apart: only a constant is known.
                    self.interval_epoch(j + 4, close)?.ok_or_else(|| {
                        PgError::unsupported(
                            "EXTRACT(EPOCH FROM interval) of an interval other than a constant or a parameter is not supported by Lakeserve",
                        )
                    })?
                } else {
                    // A timestamp with a time zone is an instant; a date or a timestamp without
                    // one is read as if at UTC, whatever the session's zone.
                    let x = self.render(j + 4, close)?;
                    self.with_operand(&x, (j + 4, close), |_, x| {
                        format!(
                            "(CASE WHEN typeof({x}) = 'timestamp' \
                             THEN CAST(unix_micros(CAST({x} AS TIMESTAMP)) AS DOUBLE) / 1000000 \
                             ELSE CAST(unix_date(CAST({x} AS DATE)) AS DOUBLE) * 86400 + hour({x}) * 3600 \
                             + minute({x}) * 60 + CAST(extract(SECOND FROM {x}) AS DOUBLE) END)"
                        )
                    })?
                };
                self.emit(j, &epoch);
                return Ok(close + 1);
            }
            Kind::Word
                if (token.is("extract")
                    && next.as_ref().is_some_and(|t| t.kind == Kind::LeftParen)
                    && self
                        .token(j + 2)
                        .is_some_and(|t| t.is("dow") || t.is("isodow"))
                    && self.token(j + 3).is_some_and(|t| t.is("from")))
                    || (token.is("date_part")
                        && next.as_ref().is_some_and(|t| t.kind == Kind::LeftParen)
                        && self.token(j + 2).is_some_and(|t| {
                            t.kind == Kind::String
                                && (t.value().eq_ignore_ascii_case("dow")
                                    || t.value().eq_ignore_ascii_case("isodow"))
                        })
                        && self.token(j + 3).is_some_and(|t| t.kind == Kind::Comma)) =>
            {
                // PostgreSQL's dow counts from Sunday as 0, and Spark's from Sunday as 1.
                // Both count isodow from Monday as 1 to Sunday as 7.
                let iso = self
                    .token(j + 2)
                    .is_some_and(|t| t.value().eq_ignore_ascii_case("isodow"));
                let close = self.close_of(j + 1)?;
                let x = self.render(j + 4, close)?;
                let day = if iso {
                    format!("extract(DOW_ISO FROM {x})")
                } else {
                    format!("(extract(DOW FROM {x}) - 1)")
                };
                self.emit(j, &day);
                return Ok(close + 1);
            }
            Kind::Word
                if token.is("array")
                    && next.as_ref().is_some_and(|t| t.kind == Kind::LeftBracket) =>
            {
                let close = self.close_of(j + 1)?;
                self.emit(j, "array(");
                self.write(j + 2, close, true)?;
                self.out.push(')');
                return Ok(close + 1);
            }
            Kind::Word if token.is("limit") && next.as_ref().is_some_and(|t| t.is("all")) => {
                return Ok(j + 2);
            }
            Kind::Word
                if next.as_ref().is_some_and(|t| t.kind == Kind::LeftParen)
                    && !previous_is_period =>
            {
                if let Some(next) = self.write_function(j)? {
                    return Ok(next);
                }
                let renamed = match token.text.to_ascii_lowercase().as_str() {
                    "gen_random_uuid" | "uuid_generate_v4" => "uuid",
                    "array_agg" => return self.write_array_agg(j),
                    "strpos" => "instr",
                    "pg_sleep" => {
                        return Err(PgError::unsupported(
                            "pg_sleep is not supported by Lakeserve",
                        ));
                    }
                    _ => token.text,
                };
                self.emit(j, renamed);
            }
            _ => self.emit(j, token.text),
        }
        Ok(j + 1)
    }
}

/// Functions whose value changes from one call to the next, which a rewrite must not repeat.
const VOLATILE: &[&str] = &[
    "rand",
    "random",
    "randn",
    "randstr",
    "uniform",
    "uuid",
    "gen_random_uuid",
    "uuid_generate_v4",
    "shuffle",
    "monotonically_increasing_id",
];

impl Writer<'_, '_> {
    /// Fails unless `bytes` more fit in the translation.
    fn fits(&self, bytes: usize) -> Result<(), PgError> {
        if self.out.len().saturating_add(bytes) > self.limit {
            return Err(too_long(self.limit));
        }
        Ok(())
    }

    /// Whether the tokens from `start` to `end` call a function whose value changes from one
    /// call to the next.
    fn volatile(&self, start: usize, end: usize) -> bool {
        (start..end.saturating_sub(1)).any(|k| {
            self.tokens[k].kind == Kind::Word
                && self.tokens[k + 1].kind == Kind::LeftParen
                && VOLATILE.iter().any(|f| self.tokens[k].is(f))
        })
    }

    /// What `shape` writes of `x`, the translation of the tokens from `start` to `end`, which it
    /// is given as an operand that an operator may bind and as a function's argument, and which
    /// is evaluated once however often the shape uses it. It fails before it is built if it
    /// would not fit in the translation.
    fn with_operand(
        &self,
        x: &str,
        (start, end): (usize, usize),
        shape: impl Fn(&str, &str) -> String,
    ) -> Result<String, PgError> {
        let bare = shape("", "").len();
        let uses = shape("_", "_").len().saturating_sub(bare);
        if uses > 1 && self.volatile(start, end) {
            // A lambda evaluates what would change from one evaluation to the next once.
            self.fits(bare + uses * 4 + x.len() + 48)?;
            return Ok(format!(
                "element_at(transform(array({x}), pg_x -> {}), 1)",
                shape("pg_x", "pg_x")
            ));
        }
        self.fits(uses.saturating_mul(x.len() + 2).saturating_add(bare))?;
        let simple = x
            .chars()
            .all(|c| c.is_alphanumeric() || matches!(c, '_' | '.' | '`'));
        Ok(if simple {
            shape(x, x)
        } else {
            shape(&format!("({x})"), x)
        })
    }

    /// PostgreSQL's text of `x`, of the tokens `range`, which `x::text` gives.
    fn text_of(&self, x: &str, range: (usize, usize)) -> Result<String, PgError> {
        self.with_operand(x, range, |_, x| {
            format!("{PG_TEXT}({x}, CAST({x} AS STRING))")
        })
    }

    /// `x`, of the tokens `range`, truncated toward zero to `places` decimal places, a multiple
    /// of `unit`, with that scale. An infinity and NaN are their own.
    fn truncated(
        &self,
        x: &str,
        unit: &str,
        places: i32,
        range: (usize, usize),
    ) -> Result<String, PgError> {
        self.with_operand(x, range, |x, arg| {
            format!(
                "round(CASE WHEN {x} % {unit} = 0 OR isnan({x} % {unit}) THEN {arg} \
                 ELSE {x} - {x} % {unit} END, {places})"
            )
        })
    }
}

impl Writer<'_, '_> {
    /// Writes `CAST(x AS type)` at `j` with the type named as Spark names it, as `x::type` is:
    /// the index after it, or `None` if it is not that form.
    fn write_cast(&mut self, j: usize) -> Result<Option<usize>, PgError> {
        let close = self.close_of(j + 1)?;
        let mut k = j + 2;
        let mut as_at = None;
        while k < close {
            match self.tokens[k].kind {
                Kind::LeftParen | Kind::LeftBracket => k = self.close_of(k)?,
                _ if self.tokens[k].is("as") => {
                    as_at = Some(k);
                    break;
                }
                _ => {}
            }
            k += 1;
        }
        let Some(as_at) = as_at else {
            return Ok(None);
        };
        let tokens = self.tokens;
        let mapped = map_type_checked(&tokens[as_at + 1..close])?
            .filter(|(_, used, _)| as_at + 1 + used == close);
        if let Some((spark, _, oid)) = &mapped
            && as_at == j + 3
        {
            // A constant cast to a PostgreSQL type is the constant PostgreSQL reads.
            let operand = &tokens[j + 2];
            let bare = bare_numeric(&tokens[as_at + 1..close]);
            let replacement = match operand.kind {
                Kind::String => typed_literal(*oid, &operand.value())?.map(|literal| {
                    if bare {
                        literal
                    } else {
                        format!("CAST({literal} AS {spark})")
                    }
                }),
                Kind::Number if bare => number_decimal(operand.text)?,
                Kind::Number => integer_literal(operand.text, *oid),
                Kind::Param if bare => {
                    let literal = self.params.literal(operand.param().unwrap_or(0))?;
                    is_decimal_literal(&literal).then_some(literal)
                }
                _ => None,
            };
            if let Some(replacement) = replacement {
                self.emit(j, &replacement);
                return Ok(Some(close + 1));
            }
        }
        if text_target(&tokens[as_at + 1..close]) == Some(close - as_at - 1)
            && casts_to_text(tokens)
        {
            let x = self.render(j + 2, as_at)?;
            let text = self.text_of(&x, (j + 2, as_at))?;
            self.emit(j, &text);
            return Ok(Some(close + 1));
        }
        self.emit(j, self.tokens[j].text);
        self.emit(j + 1, "(");
        self.write(j + 2, as_at, false)?;
        self.emit(as_at, "AS");
        match mapped {
            Some((spark, _, _)) => self.emit(as_at + 1, &spark),
            _ if as_at + 1 < close => {
                // A type of Spark's passes through as written.
                self.emit(as_at + 1, self.tokens[as_at + 1].text);
                self.write(as_at + 2, close, false)?;
            }
            _ => {}
        }
        self.emit(close, ")");
        Ok(Some(close + 1))
    }

    /// Writes `type 'text'` at `j`, whose type takes `used` tokens, as the value PostgreSQL
    /// reads from the text: the index after it.
    fn write_typed_literal(&mut self, j: usize, used: usize) -> Result<usize, PgError> {
        let tokens = self.tokens;
        let Some((spark, _, oid)) = map_type_checked(&tokens[j..])? else {
            return Err(PgError::syntax("a typed literal needs a type"));
        };
        let value = tokens[j + used].value();
        let text = match typed_literal(oid, &value)? {
            Some(literal) if bare_numeric(&tokens[j..]) => literal,
            Some(literal) => format!("CAST({literal} AS {spark})"),
            None => format!("CAST({} AS {spark})", spark_string(&value)),
        };
        self.emit(j, &text);
        Ok(j + used + 1)
    }

    /// The text, the factor and the index after `n * INTERVAL 'text'` or `INTERVAL 'text' * n`
    /// at `j`, with `n` an integer constant that no operator about it binds more tightly.
    fn scaled_interval(&self, j: usize) -> Option<(String, i64, usize)> {
        let operator = |k: usize, ops: &[&str]| {
            self.token(k)
                .is_some_and(|t| t.kind == Kind::Operator && ops.contains(&t.text))
        };
        let factor = |k: usize| {
            self.token(k)
                .filter(|t| t.kind == Kind::Number && t.text.bytes().all(|b| b.is_ascii_digit()))
                .and_then(|t| t.text.parse::<i64>().ok())
        };
        let literal = |k: usize| {
            (self.token(k).is_some_and(|t| t.is("interval"))
                && self.token(k + 1).is_some_and(|t| t.kind == Kind::String)
                && !self.interval_fields(k + 2))
            .then(|| self.tokens[k + 1].value().into_owned())
        };
        let bound_before = j > 0 && operator(j - 1, &["*", "/", "%", "^"]);
        let bound_after = |k: usize| {
            operator(k, &["^"])
                || self
                    .token(k)
                    .is_some_and(|t| matches!(t.kind, Kind::DoubleColon | Kind::LeftBracket))
        };
        if bound_before {
            return None;
        }
        if let Some(n) = factor(j)
            && operator(j + 1, &["*"])
            && let Some(text) = literal(j + 2)
            && !bound_after(j + 4)
        {
            return Some((text, n, j + 4));
        }
        if let Some(text) = literal(j)
            && operator(j + 2, &["*"])
            && let Some(n) = factor(j + 3)
            && !bound_after(j + 4)
        {
            return Some((text, n, j + 4));
        }
        None
    }

    /// Whether the token at `j` names the fields of an interval literal, `INTERVAL '1' DAY`,
    /// which Spark reads as written.
    fn interval_fields(&self, j: usize) -> bool {
        self.token(j).is_some_and(|t| {
            [
                "year", "years", "month", "months", "week", "weeks", "day", "days", "hour",
                "hours", "minute", "minutes", "second", "seconds",
            ]
            .iter()
            .any(|field| t.is(field))
        })
    }

    /// Whether the expression from `start` to `end` is known to be an interval: a literal,
    /// a cast or a parameter of that type.
    fn is_interval(&self, start: usize, end: usize) -> bool {
        let tokens = &self.tokens[start..end];
        let interval = |range: &[Token<'_>]| {
            map_type(range)
                .is_some_and(|(_, used, oid)| used == range.len() && oid == oid::INTERVAL)
        };
        match tokens {
            [] => false,
            [only] => {
                only.kind == Kind::Param
                    && self
                        .params
                        .literal(only.param().unwrap_or(0))
                        .is_ok_and(|l| {
                            l.starts_with("make_interval(")
                                || l.starts_with("CAST(NULL AS INTERVAL")
                        })
            }
            [first, second] if first.is("interval") && second.kind == Kind::String => true,
            [first, .., last]
                if first.kind == Kind::LeftParen
                    && last.kind == Kind::RightParen
                    && self.closes.get(start) == Some(&(end - 1)) =>
            {
                self.is_interval(start + 1, end - 1)
            }
            [first, .., last]
                if first.is("cast")
                    && last.kind == Kind::RightParen
                    && self.closes.get(start + 1) == Some(&(end - 1)) =>
            {
                tokens
                    .iter()
                    .rposition(|t| t.is("as"))
                    .is_some_and(|a| interval(&tokens[a + 1..tokens.len() - 1]))
            }
            _ => {
                let mut depth = 0i32;
                let mut cast = None;
                for (k, t) in tokens.iter().enumerate() {
                    match t.kind {
                        Kind::LeftParen | Kind::LeftBracket => depth += 1,
                        Kind::RightParen | Kind::RightBracket => depth -= 1,
                        Kind::DoubleColon if depth == 0 => cast = Some(k),
                        _ => {}
                    }
                }
                cast.is_some_and(|k| interval(&tokens[k + 1..]))
            }
        }
    }

    /// PostgreSQL's epoch of the interval from `start` to `end`, if it is a constant as a
    /// whole: a literal, a cast of a string, or a parameter, cast or not.
    fn interval_epoch(&self, start: usize, end: usize) -> Result<Option<String>, PgError> {
        let tokens = &self.tokens[start..end];
        let interval = |range: &[Token<'_>]| {
            map_type(range)
                .is_some_and(|(_, used, oid)| used == range.len() && oid == oid::INTERVAL)
        };
        let constant = |operand: &Token<'_>| -> Result<Option<String>, PgError> {
            match operand.kind {
                Kind::String => Ok(Some(crate::types::interval_text_epoch(&operand.value())?)),
                Kind::Param => {
                    let literal = self.params.literal(operand.param().unwrap_or(0))?;
                    // A statement is described with its parameters NULL.
                    if literal.starts_with("CAST(NULL AS ") {
                        return Ok(Some("CAST(NULL AS DOUBLE)".into()));
                    }
                    Ok(
                        crate::types::rendered_interval(&literal).map(|(months, days, micros)| {
                            crate::types::interval_epoch(months, days, micros)
                        }),
                    )
                }
                _ => Ok(None),
            }
        };
        match tokens {
            [only] if only.kind == Kind::Param => constant(only),
            [first, second] if first.is("interval") && second.kind == Kind::String => {
                constant(second)
            }
            [operand, cast, rest @ ..]
                if matches!(operand.kind, Kind::String | Kind::Param)
                    && cast.kind == Kind::DoubleColon
                    && interval(rest) =>
            {
                constant(operand)
            }
            [cast, open, operand, as_, rest @ .., close]
                if cast.is("cast")
                    && open.kind == Kind::LeftParen
                    && as_.is("as")
                    && close.kind == Kind::RightParen
                    && self.closes.get(start + 1) == Some(&(end - 1))
                    && interval(rest) =>
            {
                constant(operand)
            }
            [first, .., last]
                if first.kind == Kind::LeftParen
                    && last.kind == Kind::RightParen
                    && self.closes.get(start) == Some(&(end - 1)) =>
            {
                self.interval_epoch(start + 1, end - 1)
            }
            _ => Ok(None),
        }
    }

    /// The arguments of the call whose `(` is at `open`: the ranges of their tokens.
    fn arguments(&self, open: usize) -> Result<Vec<(usize, usize)>, PgError> {
        let close = self.close_of(open)?;
        let mut arguments = Vec::new();
        if close == open + 1 {
            return Ok(arguments);
        }
        let mut start = open + 1;
        let mut k = open + 1;
        while k < close {
            match self.tokens[k].kind {
                Kind::LeftParen | Kind::LeftBracket => k = self.close_of(k)?,
                Kind::Comma => {
                    arguments.push((start, k));
                    start = k + 1;
                }
                _ => {}
            }
            k += 1;
        }
        arguments.push((start, close));
        Ok(arguments)
    }

    /// The value of the argument from `start` to `end` if it is one string literal.
    fn string_argument(&self, (start, end): (usize, usize)) -> Option<String> {
        (end == start + 1 && self.tokens[start].kind == Kind::String)
            .then(|| self.tokens[start].value().into_owned())
    }

    /// Writes a call at `j` to a function that PostgreSQL and Spark both have but mean
    /// differently by, as PostgreSQL means it, or fails if Lakeserve cannot: the index after
    /// it, or `None` for a function that is written as it is.
    fn write_function(&mut self, j: usize) -> Result<Option<usize>, PgError> {
        let name = self.tokens[j].text.to_ascii_lowercase();
        if !matches!(
            name.as_str(),
            "log"
                | "trunc"
                | "to_timestamp"
                | "to_date"
                | "to_char"
                | "regexp_replace"
                | "regexp_matches"
                | "age"
                | "concat"
                | "substring"
                | "floor"
                | "ceil"
                | "ceiling"
        ) {
            return Ok(None);
        }
        let open = j + 1;
        let close = self.close_of(open)?;
        let args = self.arguments(open)?;
        let unsupported =
            |what: &str| PgError::unsupported(format!("{what} is not supported by Lakeserve"));
        let text = match (name.as_str(), args.len()) {
            // PostgreSQL's log of one argument is in base 10; Spark's is natural.
            ("log", 1) => {
                let x = self.render(args[0].0, args[0].1)?;
                format!("log10({x})")
            }
            ("trunc", 1) => {
                let x = self.render(args[0].0, args[0].1)?;
                self.truncated(&x, "1", 0, args[0])?
            }
            // Spark's trunc of a date by a unit, which PostgreSQL has not.
            ("trunc", 2) if self.string_argument(args[1]).is_some() => return Ok(None),
            ("trunc", 2) => {
                let places = &self.tokens[args[1].0..args[1].1];
                let places: Option<i32> = match places {
                    [n] if n.kind == Kind::Number => n.text.parse().ok(),
                    [sign, n] if sign.text == "-" && n.kind == Kind::Number => {
                        n.text.parse::<i32>().ok().map(|n| -n)
                    }
                    _ => None,
                };
                let places = places.filter(|p| (-38..=38).contains(p)).ok_or_else(|| {
                    unsupported("trunc(x, n) with n other than a constant integer")
                })?;
                let unit = match usize::try_from(places) {
                    Ok(0) => "1".to_string(),
                    Ok(p) => format!("0.{}1", "0".repeat(p - 1)),
                    Err(_) => format!("1{}", "0".repeat(places.unsigned_abs() as usize)),
                };
                let x = self.render(args[0].0, args[0].1)?;
                self.truncated(&x, &unit, places, args[0])?
            }
            // PostgreSQL's to_timestamp of a number counts seconds from 1970.
            ("to_timestamp", 1) => {
                let x = self.render(args[0].0, args[0].1)?;
                format!("timestamp_seconds({x})")
            }
            ("to_timestamp" | "to_date", 2) => {
                let format = self.string_argument(args[1]).ok_or_else(|| {
                    unsupported(&format!("{name} with a format that is not a constant"))
                })?;
                let pattern = spark_string(&spark_parse_pattern(&format)?);
                let format = spark_string(&format);
                let x = self.render(args[0].0, args[0].1)?;
                // PostgreSQL refuses text that does not match its format, where Spark without
                // ANSI mode reads NULL.
                self.with_operand(&x, args[0], |_, x| {
                    format!(
                        "(CASE WHEN ({x}) IS NULL THEN NULL ELSE coalesce({name}({x}, {pattern}), raise_error(concat('invalid value for {name}: \"', {x}, '\" does not match the format ', {format}))) END)"
                    )
                })?
            }
            ("to_char", 2) => {
                let format = self
                    .string_argument(args[1])
                    .ok_or_else(|| unsupported("to_char with a format that is not a constant"))?;
                to_char("x", &format)?;
                let x = self.render(args[0].0, args[0].1)?;
                self.with_operand(&x, args[0], |_, x| to_char(x, &format).unwrap_or_default())?
            }
            ("regexp_replace", 4) => {
                let flags = self.string_argument(args[3]).ok_or_else(|| {
                    unsupported("regexp_replace with flags that are not constant")
                })?;
                let insensitive = match flags.as_str() {
                    "g" => false,
                    "gi" | "ig" => true,
                    _ => {
                        return Err(unsupported(&format!(
                            "regexp_replace with the flags '{flags}'"
                        ))
                        .with_hint("Lakeserve replaces every match, as the flag 'g' does"));
                    }
                };
                let pattern = if insensitive {
                    let pattern = self.string_argument(args[1]).ok_or_else(|| {
                        unsupported(
                            "regexp_replace with the flag 'i' and a pattern that is not constant",
                        )
                    })?;
                    spark_string(&format!("(?i){pattern}"))
                } else {
                    self.render(args[1].0, args[1].1)?
                };
                let replacement = self.string_argument(args[2]).ok_or_else(|| {
                    unsupported("regexp_replace with a replacement that is not constant")
                })?;
                let x = self.render(args[0].0, args[0].1)?;
                format!(
                    "regexp_replace({x}, {pattern}, {})",
                    spark_string(&spark_replacement(&replacement))
                )
            }
            ("regexp_replace", 3) => {
                return Err(unsupported("regexp_replace without the flag 'g'").with_hint(
                    "PostgreSQL replaces the first match only, and Lakeserve every match: add 'g' to replace every match",
                ));
            }
            ("regexp_matches", _) => {
                return Err(unsupported("regexp_matches")
                    .with_hint("use regexp_extract or regexp_extract_all"));
            }
            ("age", _) => {
                return Err(unsupported("age")
                    .with_hint("subtract the timestamps, or use datediff or months_between"));
            }
            // PostgreSQL's floor and ceil keep a double a double, where Spark's make it a
            // bigint, which a double beyond its range would overflow. An integral value, an
            // infinity and NaN are their own.
            ("floor" | "ceil" | "ceiling", 1) => {
                let x = self.render(args[0].0, args[0].1)?;
                let (sign, step) = if name == "floor" {
                    ("<", "-")
                } else {
                    (">", "+")
                };
                self.with_operand(&x, args[0], |x, arg| {
                    format!(
                        "round(CASE WHEN {x} % 1 = 0 OR isnan({x} % 1) THEN {arg} \
                         WHEN {x} % 1 {sign} 0 THEN {x} - {x} % 1 {step} 1 ELSE {x} - {x} % 1 END, 0)"
                    )
                })?
            }
            ("substring", _) => match self.substring_pattern(open, close)? {
                Some((x, pattern)) => {
                    let group = usize::from(regex_has_group(&pattern));
                    let pattern = spark_string(&pattern);
                    let x_range = (open + 1, self.substring_operand_end(open, close));
                    // PostgreSQL's is NULL where nothing matches, and Spark's empty.
                    self.with_operand(&x, x_range, |x, arg| {
                        format!(
                            "(CASE WHEN {x} RLIKE {pattern} THEN regexp_extract({arg}, {pattern}, {group}) END)"
                        )
                    })?
                }
                None => return Ok(None),
            },
            // PostgreSQL's concat skips NULLs, where Spark's is NULL if any argument is.
            ("concat", n) if n > 0 => {
                let arguments = self.render(open + 1, close)?;
                format!("concat_ws('', {arguments})")
            }
            _ => return Ok(None),
        };
        self.emit(j, &text);
        Ok(Some(close + 1))
    }

    /// Where the string operand of `substring(...)` with its `(` at `open` ends: at its `FROM`,
    /// `SIMILAR` or first comma.
    fn substring_operand_end(&self, open: usize, close: usize) -> usize {
        let mut k = open + 1;
        while k < close {
            let t = &self.tokens[k];
            match t.kind {
                Kind::LeftParen | Kind::LeftBracket => {
                    k = self.closes.get(k).copied().unwrap_or(close).min(close);
                }
                Kind::Comma => return k,
                _ if t.is("from") || t.is("similar") || t.is("for") => return k,
                _ => {}
            }
            k += 1;
        }
        close
    }

    /// The translated string and the regular expression of `substring(x FROM 'pattern')` or
    /// `substring(x, 'pattern')` with its `(` at `open`, which PostgreSQL reads as a match of the
    /// pattern; `None` for `substring` of a position. The SQL regular expressions of
    /// `SIMILAR` and of `FROM ... FOR` fail.
    fn substring_pattern(
        &mut self,
        open: usize,
        close: usize,
    ) -> Result<Option<(String, String)>, PgError> {
        let end = self.substring_operand_end(open, close);
        if end == close {
            return Ok(None);
        }
        let keyword = &self.tokens[end];
        if keyword.is("similar") {
            return Err(PgError::unsupported(
                "substring(... SIMILAR ...) is not supported by Lakeserve",
            )
            .with_hint("use substring(x FROM 'regular expression')"));
        }
        if keyword.is("for") {
            return Ok(None);
        }
        let mut pattern_end = close;
        let mut k = end + 1;
        while k < close {
            match self.tokens[k].kind {
                Kind::LeftParen | Kind::LeftBracket => {
                    k = self.closes.get(k).copied().unwrap_or(close).min(close);
                }
                Kind::Comma => {
                    pattern_end = k;
                    break;
                }
                _ if self.tokens[k].is("for") => {
                    pattern_end = k;
                    break;
                }
                _ => {}
            }
            k += 1;
        }
        let pattern = match &self.tokens[end + 1..pattern_end] {
            [string] if string.kind == Kind::String => string.value().into_owned(),
            [param] if param.kind == Kind::Param => {
                match spark_string_value(&self.params.literal(param.param().unwrap_or(0))?) {
                    Some(pattern) => pattern,
                    None => return Ok(None),
                }
            }
            _ => return Ok(None),
        };
        if pattern_end < close {
            return Err(PgError::unsupported(
                "substring(x FROM pattern FOR escape), of SQL regular expressions, is not supported by Lakeserve",
            )
            .with_hint("use substring(x FROM 'regular expression')"));
        }
        let x = self.render(open + 1, end)?;
        Ok(Some((x, pattern)))
    }

    /// Writes `array_agg(x)` at `j`, which keeps NULLs as PostgreSQL's does, where Spark's
    /// ignores them unless told to respect them.
    fn write_array_agg(&mut self, j: usize) -> Result<usize, PgError> {
        let close = self.close_of(j + 1)?;
        let mut k = j + 2;
        while k < close {
            match self.tokens[k].kind {
                Kind::LeftParen | Kind::LeftBracket => k = self.close_of(k)?,
                _ if self.tokens[k].is("order") => {
                    return Err(PgError::unsupported(
                        "array_agg(... ORDER BY ...) is not supported by Lakeserve",
                    )
                    .with_hint(
                        "aggregate an ordered subquery, or sort the array with array_sort",
                    ));
                }
                _ => {}
            }
            k += 1;
        }
        // Over no rows PostgreSQL's is NULL, where Spark's is an empty array; with NULLs kept,
        // only no rows make an empty array.
        self.emit(j, "");
        let start = self.out.len();
        self.out.push_str(self.tokens[j].text);
        self.emit(j + 1, "(");
        self.write(j + 2, close, false)?;
        self.out.push_str(" RESPECT NULLS");
        self.emit(close, ")");
        let mut end = close + 1;
        let word = |k: usize, w: &str| self.tokens.get(k).is_some_and(|t| t.is(w));
        let opens = |k: usize| {
            self.tokens
                .get(k)
                .is_some_and(|t| t.kind == Kind::LeftParen)
        };
        if word(end, "filter") && opens(end + 1) {
            let filter_end = self.close_of(end + 1)? + 1;
            self.write(end, filter_end, false)?;
            end = filter_end;
        }
        if word(end, "over") {
            let over_end = if opens(end + 1) {
                self.close_of(end + 1)? + 1
            } else {
                (end + 2).min(self.tokens.len())
            };
            self.write(end, over_end, false)?;
            end = over_end;
        }
        let aggregate = self.out.split_off(start);
        self.out.push_str(&format!(
            "(CASE WHEN size({aggregate}) = 0 THEN NULL ELSE {aggregate} END)"
        ));
        Ok(end)
    }
}

/// Where a parameter's type can be told from in a statement.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum ParamContext {
    /// Compared with, or assigned to, the column `name`, of the table or alias `qualifier` if
    /// it is qualified; `array` if the parameter is a list of its values, as in `= ANY($1)`.
    Column {
        qualifier: Option<String>,
        name: String,
        array: bool,
    },
    /// The value of the `index`th column of an `INSERT`, or of the column it names.
    Insert { index: usize, name: Option<String> },
    /// A count, as of `LIMIT` and `OFFSET`.
    Count,
    /// Cast to a type, which is the parameter's.
    Cast(u32),
}

/// What tells the types of a statement's parameters: their contexts, and the tables the
/// statement reads or writes, as Spark names them.
#[derive(Debug, Default)]
pub(crate) struct ParamHints {
    pub contexts: Vec<(usize, ParamContext)>,
    pub tables: Vec<String>,
    pub insert_table: Option<String>,
    /// The names that qualify the columns of each table: its alias, and its own name, in
    /// lower case.
    pub aliases: Vec<(String, String)>,
}

impl ParamHints {
    /// The table that `qualifier` names, if one does.
    pub fn table_of(&self, qualifier: &str) -> Option<&String> {
        let qualifier = qualifier.to_lowercase();
        self.aliases
            .iter()
            .find(|(alias, _)| *alias == qualifier)
            .map(|(_, table)| table)
    }
}

/// The name made of the identifiers at `start`, `a.b.c`, as Spark text, and the index after it.
fn qualified_name(tokens: &[Token<'_>], start: usize, database: &str) -> Option<(String, usize)> {
    let mut parts = Vec::new();
    let mut j = start;
    loop {
        let token = tokens.get(j)?;
        if !token.is_identifier() {
            return None;
        }
        parts.push(token.value().into_owned());
        if tokens.get(j + 1).is_some_and(|t| t.kind == Kind::Period)
            && tokens.get(j + 2).is_some_and(Token::is_identifier)
        {
            j += 2;
        } else {
            break;
        }
    }
    if parts.len() > 1 && parts[0] == "public" {
        parts[0] = database.to_string();
    }
    if parts.len() == 1 && (parts[0].starts_with("pg_") || parts[0] == "information_schema") {
        return None;
    }
    Some((
        parts
            .iter()
            .map(|p| quote_identifier(p))
            .collect::<Vec<_>>()
            .join("."),
        j + 1,
    ))
}

/// The column that the identifiers ending at `end` name, and the table or alias that
/// qualifies it, if any.
fn column_before(tokens: &[Token<'_>], end: usize) -> Option<(Option<String>, String)> {
    let token = tokens.get(end)?;
    if !token.is_identifier() || is_keyword(token) {
        return None;
    }
    let qualifier = end
        .checked_sub(2)
        .filter(|&q| tokens[q + 1].kind == Kind::Period && tokens[q].is_identifier())
        .map(|q| tokens[q].value().into_owned());
    Some((qualifier, token.value().into_owned()))
}

fn column_context((qualifier, name): (Option<String>, String), array: bool) -> ParamContext {
    ParamContext::Column {
        qualifier,
        name,
        array,
    }
}

fn is_keyword(token: &Token<'_>) -> bool {
    token.kind == Kind::Word
        && matches!(
            token.text.to_ascii_lowercase().as_str(),
            "and"
                | "or"
                | "not"
                | "where"
                | "select"
                | "set"
                | "values"
                | "null"
                | "true"
                | "false"
                | "limit"
                | "offset"
                | "on"
                | "case"
                | "when"
                | "then"
                | "else"
                | "end"
                | "in"
                | "is"
                | "like"
                | "ilike"
                | "between"
                | "any"
                | "all"
        )
}

const COMPARISONS: &[&str] = &[
    "=", "<>", "!=", "<", ">", "<=", ">=", "+", "-", "*", "/", "%",
];

/// The hints to the types of the parameters of `sql`.
pub(crate) fn param_hints(sql: &str, database: &str) -> Result<ParamHints, PgError> {
    let tokens = significant(sql)?;
    let mut hints = ParamHints::default();
    let layout = insert_layout(&tokens);
    // Where the run of parameters, literals and commas that holds each token starts, carried
    // forward so that a long `IN` list or `VALUES` tuple is read once.
    let mut run_start = 0;
    for (j, token) in tokens.iter().enumerate() {
        let in_run = |t: &Token<'_>| {
            matches!(
                t.kind,
                Kind::Comma | Kind::Param | Kind::Number | Kind::String
            )
        };
        if j == 0 || !in_run(&tokens[j - 1]) {
            run_start = j;
        }
        if token.is("from")
            || token.is("join")
            || token.is("into")
            || token.is("update")
            || token.is("using")
        {
            let mut k = j + 1;
            if tokens.get(k).is_some_and(|t| t.is("only")) {
                k += 1;
            }
            if let Some((name, after)) = qualified_name(&tokens, k, database) {
                if token.is("into") {
                    hints.insert_table = Some(name.clone());
                }
                let mut a = after;
                if tokens.get(a).is_some_and(|t| t.is("as")) {
                    a += 1;
                }
                if let Some(alias) = tokens
                    .get(a)
                    .filter(|t| t.is_identifier() && !is_clause_word(t))
                {
                    hints
                        .aliases
                        .push((alias.value().to_lowercase(), name.clone()));
                }
                hints
                    .aliases
                    .push((tokens[after - 1].value().to_lowercase(), name.clone()));
                if !hints.tables.contains(&name) {
                    hints.tables.push(name);
                }
            }
        }
        let Some(n) = token.param() else {
            continue;
        };
        // `$n::type` and `CAST($n AS type)` name its own type.
        if tokens
            .get(j + 1)
            .is_some_and(|t| t.kind == Kind::DoubleColon)
            && let Some((_, _, oid)) = map_type(&tokens[j + 2..])
        {
            hints.contexts.push((n, ParamContext::Cast(oid)));
            continue;
        }
        if j >= 2
            && tokens[j - 1].kind == Kind::LeftParen
            && tokens[j - 2].is("cast")
            && tokens.get(j + 1).is_some_and(|t| t.is("as"))
            && let Some((_, _, oid)) = map_type(&tokens[j + 2..])
        {
            hints.contexts.push((n, ParamContext::Cast(oid)));
            continue;
        }
        if j > 0 && (tokens[j - 1].is("limit") || tokens[j - 1].is("offset")) {
            hints.contexts.push((n, ParamContext::Count));
            continue;
        }
        // `col op $n`.
        if j >= 2 {
            let op = &tokens[j - 1];
            let is_comparison = (op.kind == Kind::Operator && COMPARISONS.contains(&op.text))
                || op.is("like")
                || op.is("ilike");
            if is_comparison && let Some(column) = column_before(&tokens, j - 2) {
                hints.contexts.push((n, column_context(column, false)));
                continue;
            }
            // `col = ANY($n)` and `col <> ALL($n)`.
            if op.kind == Kind::LeftParen
                && j >= 3
                && (tokens[j - 2].is("any") || tokens[j - 2].is("all") || tokens[j - 2].is("some"))
                && tokens[j - 3].kind == Kind::Operator
                && let Some(column) = j.checked_sub(4).and_then(|c| column_before(&tokens, c))
            {
                hints.contexts.push((n, column_context(column, true)));
                continue;
            }
        }
        // `$n op col`.
        if let (Some(op), Some(_)) = (tokens.get(j + 1), tokens.get(j + 2)) {
            let is_comparison = op.kind == Kind::Operator && COMPARISONS.contains(&op.text);
            if is_comparison {
                let mut k = j + 2;
                while tokens.get(k + 1).is_some_and(|t| t.kind == Kind::Period) {
                    k += 2;
                }
                if let Some(column) = column_before(&tokens, k) {
                    hints.contexts.push((n, column_context(column, false)));
                    continue;
                }
            }
        }
        // `col [NOT] IN (..., $n, ...)` and `col [NOT] BETWEEN $n AND $m`.
        if let Some(column) = in_or_between_column(&tokens, j, run_start) {
            hints.contexts.push((n, column_context(column, false)));
            continue;
        }
        // `INSERT INTO t [(cols)] VALUES (..., $n, ...)`.
        if let Some(context) = layout.as_ref().and_then(|layout| layout.context(j)) {
            hints.contexts.push((n, context));
        }
    }
    Ok(hints)
}

/// Whether `token` starts a clause, which an alias cannot be.
fn is_clause_word(token: &Token<'_>) -> bool {
    token.kind == Kind::Word
        && matches!(
            token.text.to_ascii_lowercase().as_str(),
            "where"
                | "join"
                | "inner"
                | "left"
                | "right"
                | "full"
                | "cross"
                | "natural"
                | "on"
                | "using"
                | "group"
                | "order"
                | "having"
                | "limit"
                | "offset"
                | "union"
                | "intersect"
                | "except"
                | "set"
                | "values"
                | "select"
                | "window"
                | "default"
                | "overriding"
                | "returning"
                | "when"
                | "lateral"
                | "tablesample"
        )
}

/// The column of the `IN` list or `BETWEEN` that the parameter at `j` is in; `k` is where
/// the run of parameters, literals and commas before it starts, after the `(` of an IN list.
fn in_or_between_column(
    tokens: &[Token<'_>],
    j: usize,
    k: usize,
) -> Option<(Option<String>, String)> {
    if k >= 3 && tokens[k - 1].kind == Kind::LeftParen && tokens[k - 2].is("in") {
        let mut c = k - 3;
        if tokens.get(c).is_some_and(|t| t.is("not")) {
            c = c.checked_sub(1)?;
        }
        return column_before(tokens, c);
    }
    if j >= 2 && tokens[j - 1].is("between") {
        let mut c = j - 2;
        if tokens[c].is("not") {
            c = c.checked_sub(1)?;
        }
        return column_before(tokens, c);
    }
    if j >= 4 && tokens[j - 1].is("and") && tokens[j - 3].is("between") {
        let mut c = j - 4;
        if tokens[c].is("not") {
            c = c.checked_sub(1)?;
        }
        return column_before(tokens, c);
    }
    None
}

/// The columns of an `INSERT ... VALUES` and the values written to them, found in one pass:
/// the column that each value that is a single token, as a parameter or a string, is written
/// to, by its token index.
struct InsertLayout {
    columns: Vec<String>,
    positions: HashMap<usize, usize>,
}

impl InsertLayout {
    fn context(&self, j: usize) -> Option<ParamContext> {
        let index = *self.positions.get(&j)?;
        Some(ParamContext::Insert {
            index,
            name: self.columns.get(index).cloned(),
        })
    }
}

/// The layout of `INSERT INTO t [AS a] [(cols)] [OVERRIDING ... VALUE] VALUES (...), ...`.
fn insert_layout(tokens: &[Token<'_>]) -> Option<InsertLayout> {
    if !(tokens.first()?.is("insert") && tokens.get(1)?.is("into")) {
        return None;
    }
    let (_, mut j) = qualified_name(tokens, 2, "")?;
    if tokens.get(j).is_some_and(|t| t.is("as")) {
        j += 2;
    }
    let mut columns = Vec::new();
    if tokens.get(j).is_some_and(|t| t.kind == Kind::LeftParen) {
        let close = matching(tokens, j)?;
        columns = tokens[j + 1..close]
            .iter()
            .filter(|t| t.is_identifier())
            .map(|t| t.value().into_owned())
            .collect();
        j = close + 1;
    }
    if tokens.get(j).is_some_and(|t| t.is("overriding")) {
        j += 3;
    }
    if !tokens.get(j)?.is("values") {
        return None;
    }
    let mut positions = HashMap::new();
    let mut depth = 0usize;
    let mut index = 0;
    for k in j + 1..tokens.len() {
        match tokens[k].kind {
            Kind::LeftParen | Kind::LeftBracket => {
                depth += 1;
                if depth == 1 {
                    index = 0;
                }
            }
            Kind::RightParen | Kind::RightBracket => depth = depth.saturating_sub(1),
            Kind::Comma if depth == 1 => index += 1,
            _ if depth == 1
                && matches!(tokens[k - 1].kind, Kind::LeftParen | Kind::Comma)
                && tokens
                    .get(k + 1)
                    .is_some_and(|t| matches!(t.kind, Kind::RightParen | Kind::Comma)) =>
            {
                positions.insert(k, index);
            }
            _ => {}
        }
    }
    Some(InsertLayout { columns, positions })
}

/// The string literals that `INSERT ... VALUES` gives as column values, by significant token
/// index, with the columns they are written to and their values; PostgreSQL reads them as
/// values of their columns' types.
pub(crate) fn insert_literals(sql: &str) -> Vec<(usize, ParamContext, String)> {
    let Ok(tokens) = significant(sql) else {
        return vec![];
    };
    let Some(layout) = insert_layout(&tokens) else {
        return vec![];
    };
    let mut literals: Vec<(usize, ParamContext, String)> = layout
        .positions
        .keys()
        .filter(|&&j| tokens[j].kind == Kind::String)
        .filter_map(|&j| {
            layout
                .context(j)
                .map(|context| (j, context, tokens[j].value().into_owned()))
        })
        .collect();
    literals.sort_by_key(|(j, ..)| *j);
    literals
}

/// How many rows `INSERT ... VALUES` gives: its tuples, if it is one.
pub(crate) fn insert_values_rows(sql: &str) -> Option<u64> {
    let tokens = significant(sql).ok()?;
    if !tokens.first().is_some_and(|t| t.is("insert")) {
        return None;
    }
    let values = tokens.iter().position(|t| t.is("values"))?;
    let mut depth = 0;
    let mut rows = 0;
    for token in &tokens[values + 1..] {
        match token.kind {
            Kind::LeftParen => {
                if depth == 0 {
                    rows += 1;
                }
                depth += 1;
            }
            Kind::RightParen => depth -= 1,
            Kind::Comma if depth == 0 => {}
            _ if depth == 0 => return None,
            _ => {}
        }
    }
    Some(rows)
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use super::*;

    fn spark(sql: &str) -> String {
        translate(sql, &NoParams, "default").unwrap().sql
    }

    #[test]
    fn brackets_after_an_array_type_name_the_same_array_type() {
        assert_eq!(
            spark("SELECT x::int[][3], y::text[][], z::int[] ARRAY, w::int[][1][2] FROM t"),
            "SELECT x::ARRAY<INT>, y::ARRAY<STRING>, z::ARRAY<INT>, w::ARRAY<INT> FROM t"
        );
        let tokens = significant("int[][1] FROM t").unwrap();
        assert_eq!(map_type(&tokens), Some(("ARRAY<INT>".to_string(), 6, 1007)));
    }

    #[test]
    fn postgres_syntax_becomes_spark_syntax() {
        assert_eq!(
            spark(
                r#"SELECT "u"."Name", 'a\b', E'it\'s' FROM public."Users" AS "u" WHERE "u".id::text = '1'"#
            ),
            r"SELECT `u`.`Name`, 'a\\b', 'it\'s' FROM `default`.`Users` AS `u` WHERE pg_text(`u`.id, CAST(`u`.id AS STRING)) = '1'"
        );
        assert_eq!(
            spark(
                "SELECT x::timestamptz, y::double precision, z::int[], w::pg_catalog.text FROM t"
            ),
            "SELECT x::TIMESTAMP, y::DOUBLE, z::ARRAY<INT>, pg_text(w, CAST(w AS STRING)) FROM t"
        );
        assert_eq!(
            spark("SELECT EXTRACT(EPOCH FROM ts) FROM t WHERE name ~* 'ab' AND n !~ 'x'"),
            "SELECT (CASE WHEN typeof(ts) = 'timestamp' THEN CAST(unix_micros(CAST(ts AS TIMESTAMP)) AS DOUBLE) / 1000000 \
             ELSE CAST(unix_date(CAST(ts AS DATE)) AS DOUBLE) * 86400 + hour(ts) * 3600 + minute(ts) * 60 \
             + CAST(extract(SECOND FROM ts) AS DOUBLE) END) FROM t WHERE name RLIKE '(?i)ab' AND n NOT RLIKE 'x'"
        );
        assert_eq!(
            spark("SELECT ARRAY[1, 2], gen_random_uuid() FROM t LIMIT ALL"),
            "SELECT array(1, 2), uuid() FROM t"
        );
    }

    #[test]
    fn parameters_become_literals() {
        let params = vec!["5L".to_string(), r"'x\'y'".to_string()];
        assert_eq!(
            translate(
                "SELECT * FROM t WHERE id = $1 AND name = $2",
                &params,
                "default"
            )
            .unwrap()
            .sql,
            r"SELECT * FROM t WHERE id = 5L AND name = 'x\'y'"
        );
        assert!(translate("SELECT $3", &params, "default").is_err());
        // In a string, `$1` is text.
        assert_eq!(spark("SELECT '$1'"), "SELECT '$1'");
    }

    #[test]
    fn create_table_maps_types_and_drops_constraints() {
        let t = translate(
            "CREATE TABLE IF NOT EXISTS \"users\" (id SERIAL PRIMARY KEY, email VARCHAR(255) NOT NULL UNIQUE, \
             org_id integer REFERENCES orgs(id) ON DELETE CASCADE, created_at timestamp with time zone DEFAULT now(), \
             data jsonb, price numeric(10, 2), tags text[], CONSTRAINT u UNIQUE (email))",
            &NoParams,
            "default",
        )
        .unwrap();
        assert_eq!(
            t.sql,
            "CREATE TABLE IF NOT EXISTS `users` (id INT NOT NULL, email STRING NOT NULL, org_id INT, \
             created_at TIMESTAMP DEFAULT now(), data STRING, price DECIMAL(10,2), tags ARRAY<STRING>)"
        );
        assert_eq!(t.notices.len(), 5, "{:?}", t.notices);
        assert_eq!(
            spark("CREATE TABLE t (a BIGINT, b STRUCT<x: INT, y: STRING>, c bool) USING iceberg"),
            "CREATE TABLE t (a BIGINT, b STRUCT<x: INT, y: STRING>, c BOOLEAN) USING iceberg"
        );
        assert_eq!(
            spark("ALTER TABLE t ADD COLUMN c timestamptz"),
            "ALTER TABLE t ADD COLUMN c TIMESTAMP"
        );
    }

    #[test]
    fn table_local_text_indexes_pass_through() {
        for query in [
            "CREATE INDEX i ON t USING text (a)",
            "CREATE INDEX IF NOT EXISTS i ON t USING text (a)",
            "DROP INDEX IF EXISTS i ON t",
        ] {
            assert_eq!(spark(query), query);
        }
    }

    #[test]
    fn what_lakeserve_lacks_fails_loudly() {
        for sql in [
            "INSERT INTO t VALUES (1) RETURNING id",
            "INSERT INTO t VALUES (1) ON CONFLICT DO NOTHING",
            "SELECT * FROM t FOR UPDATE",
            "LISTEN x",
            "CREATE UNIQUE INDEX i ON t (a)",
            "CREATE INDEX CONCURRENTLY i ON t (a)",
            "DROP INDEX i",
            "CREATE TEMP TABLE x (a int)",
            "CREATE TABLE t (a int) PARTITION BY RANGE (a)",
            "DO $$ BEGIN END $$",
        ] {
            let error = translate(sql, &NoParams, "default").unwrap_err();
            assert_eq!(
                error.code,
                crate::error::code::FEATURE_NOT_SUPPORTED,
                "{sql}"
            );
        }
    }

    #[test]
    fn parameter_contexts_come_from_columns_inserts_and_limits() {
        let hints = param_hints(
            "SELECT * FROM public.users u JOIN orgs ON u.org = orgs.id WHERE u.id = $1 AND $2 < age \
             AND name IN ($3, $4) AND ts BETWEEN $5 AND $6 AND tag = ANY($7) LIMIT $8 OFFSET $9::int",
            "default",
        )
        .unwrap();
        let column = |name: &str| ParamContext::Column {
            qualifier: None,
            name: name.into(),
            array: false,
        };
        assert_eq!(
            hints.contexts,
            vec![
                (
                    1,
                    ParamContext::Column {
                        qualifier: Some("u".into()),
                        name: "id".into(),
                        array: false
                    }
                ),
                (2, column("age")),
                (3, column("name")),
                (4, column("name")),
                (5, column("ts")),
                (6, column("ts")),
                (
                    7,
                    ParamContext::Column {
                        qualifier: None,
                        name: "tag".into(),
                        array: true
                    }
                ),
                (8, ParamContext::Count),
                (9, ParamContext::Cast(oid::INT4)),
            ]
        );
        assert_eq!(hints.tables, vec!["`default`.`users`", "`orgs`"]);
        let hints = param_hints(
            "INSERT INTO t (a, b) VALUES ($1, $2), ($3, now())",
            "default",
        )
        .unwrap();
        assert_eq!(
            hints.contexts,
            vec![
                (
                    1,
                    ParamContext::Insert {
                        index: 0,
                        name: Some("a".into())
                    }
                ),
                (
                    2,
                    ParamContext::Insert {
                        index: 1,
                        name: Some("b".into())
                    }
                ),
                (
                    3,
                    ParamContext::Insert {
                        index: 0,
                        name: Some("a".into())
                    }
                ),
            ]
        );
        assert_eq!(
            insert_values_rows("INSERT INTO t (a, b) VALUES ($1, $2), ($3, now())"),
            Some(2)
        );
        assert_eq!(insert_values_rows("INSERT INTO t SELECT * FROM s"), None);
    }

    #[test]
    fn array_comparisons_become_array_contains() {
        assert_eq!(
            spark(
                "SELECT * FROM t WHERE \"t\".\"kind\" = ANY(ARRAY['a', 'b']) AND id <> ALL(ARRAY[1])"
            ),
            "SELECT * FROM t WHERE array_contains(array('a', 'b'), `t`.`kind`) AND NOT array_contains(array(1), id)"
        );
        assert_eq!(
            spark("SELECT lower(name)::text = ANY(x) FROM t"),
            "SELECT (CASE WHEN size(x) = 0 THEN false ELSE array_contains(x, pg_text(lower(name), CAST(lower(name) AS STRING))) END) FROM t"
        );
        assert_eq!(
            spark("SELECT * FROM t WHERE id = ANY (SELECT id FROM s)"),
            "SELECT * FROM t WHERE id = ANY (SELECT id FROM s)"
        );
        assert!(translate("SELECT 1 WHERE 2 > ANY(x)", &NoParams, "default").is_err());
    }

    #[test]
    fn insert_literals_are_cast_to_their_columns() {
        let sql = "INSERT INTO t (a, b) VALUES ('2024-01-02 03:04:05+00', 'x'), (now(), 'y'::text)";
        let literals = insert_literals(sql);
        assert_eq!(
            literals,
            vec![
                (
                    10,
                    ParamContext::Insert {
                        index: 0,
                        name: Some("a".into())
                    },
                    "2024-01-02 03:04:05+00".to_string()
                ),
                (
                    12,
                    ParamContext::Insert {
                        index: 1,
                        name: Some("b".into())
                    },
                    "x".to_string()
                ),
            ]
        );
        let literals = HashMap::from([(10, "TIMESTAMP '2024-01-02 03:04:05+00:00'".to_string())]);
        assert_eq!(
            translate_with_literals(sql, &NoParams, "default", &literals)
                .unwrap()
                .sql,
            "INSERT INTO t (a, b) VALUES (TIMESTAMP '2024-01-02 03:04:05+00:00', 'x'), (now(), 'y'::STRING)"
        );
        assert!(insert_literals("SELECT 'a'").is_empty());
    }

    #[test]
    fn command_tags_name_the_command() {
        assert_eq!(command_tag("select 1", 1), "SELECT 1");
        assert_eq!(command_tag("INSERT INTO t VALUES (1)", 1), "INSERT 0 1");
        assert_eq!(
            command_tag("create or replace view v as select 1", 0),
            "CREATE VIEW"
        );
        assert_eq!(
            command_tag("CREATE TABLE IF NOT EXISTS t (a int)", 0),
            "CREATE TABLE"
        );
        assert_eq!(command_tag("drop table t", 0), "DROP TABLE");
        assert_eq!(command_tag("CREATE DATABASE d", 0), "CREATE SCHEMA");
    }

    #[test]
    fn create_table_columns_and_constraints_parse_structurally() {
        // A comparison in a CHECK is not a type's bracket, and the column after it stays.
        assert_eq!(
            spark("CREATE TABLE t (a int, CHECK (a < 4), b text NOT NULL)"),
            "CREATE TABLE t (a INT, b STRING NOT NULL)"
        );
        assert_eq!(
            spark(
                "CREATE TABLE t (n INT CHECK (n > 0 AND n < 5), m MAP<STRING, ARRAY<INT>>, s STRUCT<x: INT, y: DECIMAL(10, 2)>)"
            ),
            "CREATE TABLE t (n INT, m MAP<STRING, ARRAY<INT>>, s STRUCT<x: INT, y: DECIMAL(10, 2)>)"
        );
        // `DEFAULT NULL` is no default; other defaults stay, and so does what follows them.
        assert_eq!(
            spark(
                "CREATE TABLE t (a int DEFAULT NULL, b int DEFAULT 1 NOT NULL, c text DEFAULT 'x' NULL)"
            ),
            "CREATE TABLE t (a INT, b INT DEFAULT 1 NOT NULL, c STRING DEFAULT 'x')"
        );
        // A table's primary key makes its columns NOT NULL.
        for sql in [
            "CREATE TABLE t (a int, b text, c int, PRIMARY KEY (a, b))",
            "CREATE TABLE t (a int, b text, c int, CONSTRAINT pk PRIMARY KEY (a, b))",
        ] {
            let t = translate(sql, &NoParams, "default").unwrap();
            assert_eq!(
                t.sql, "CREATE TABLE t (a INT NOT NULL, b STRING NOT NULL, c INT)",
                "{sql}"
            );
            assert_eq!(t.notices.len(), 1, "{:?}", t.notices);
        }
        assert_eq!(
            spark("CREATE TABLE t (a int NOT NULL, PRIMARY KEY (a))"),
            "CREATE TABLE t (a INT NOT NULL)"
        );
    }

    #[test]
    fn cast_maps_types_as_double_colon_does() {
        assert_eq!(
            spark(
                "SELECT CAST(200 AS int8), CAST(x AS timestamp), CAST(f(a, b) AS double precision), CAST(y AS STRUCT<a: INT>) FROM t"
            ),
            "SELECT 200L, CAST(x AS TIMESTAMP_NTZ), CAST(f(a, b) AS DOUBLE), CAST(y AS STRUCT<a: INT>) FROM t"
        );
        let hints = param_hints("SELECT CAST($1 AS int8), $2::oid", "default").unwrap();
        assert_eq!(
            hints.contexts,
            vec![
                (1, ParamContext::Cast(oid::INT8)),
                (2, ParamContext::Cast(oid::OID))
            ]
        );
    }

    #[test]
    fn any_rewrites_only_whole_operands_and_regex_keeps_tokens_apart() {
        for sql in [
            "SELECT 1+2 = ANY(ARRAY[3])",
            "SELECT - x = ANY(ARRAY[3]) FROM t",
            "SELECT * FROM t WHERE a || b = ANY(ARRAY['x'])",
            "SELECT * FROM t WHERE CASE WHEN a THEN 1 END = ANY(ARRAY[1])",
        ] {
            let error = translate(sql, &NoParams, "default").unwrap_err();
            assert_eq!(
                error.code,
                crate::error::code::FEATURE_NOT_SUPPORTED,
                "{sql}"
            );
        }
        assert_eq!(
            spark("SELECT (1+2) = ANY(ARRAY[3]) FROM t WHERE(x)=ANY(y) OR NOT z = ANY(w)"),
            "SELECT array_contains(array(3), (1+2)) FROM t WHERE(CASE WHEN size(y) = 0 THEN false ELSE array_contains(y, (x)) END) \
             OR NOT (CASE WHEN size(w) = 0 THEN false ELSE array_contains(w, z) END)"
        );
        assert_eq!(
            spark("SELECT id~'x', id!~*'y' FROM t"),
            "SELECT id RLIKE 'x', id NOT RLIKE '(?i)y' FROM t"
        );
    }

    #[test]
    fn parameter_hints_keep_qualifiers_and_resolve_aliases() {
        let hints = param_hints(
            "SELECT * FROM t JOIN public.u AS x ON t.a = x.a JOIN v w ON w.b = t.b \
             WHERE x.id = $1 AND x.id <> ALL($2) AND $3 = w.id AND t.id IN ($4)",
            "default",
        )
        .unwrap();
        let column = |qualifier: &str, name: &str, array: bool| ParamContext::Column {
            qualifier: Some(qualifier.into()),
            name: name.into(),
            array,
        };
        assert_eq!(
            hints.contexts,
            vec![
                (1, column("x", "id", false)),
                (2, column("x", "id", true)),
                (3, column("w", "id", false)),
                (4, column("t", "id", false)),
            ]
        );
        assert_eq!(
            hints.table_of("X").map(String::as_str),
            Some("`default`.`u`")
        );
        assert_eq!(
            hints.table_of("u").map(String::as_str),
            Some("`default`.`u`")
        );
        assert_eq!(hints.table_of("w").map(String::as_str), Some("`v`"));
        assert_eq!(hints.table_of("t").map(String::as_str), Some("`t`"));
    }

    #[test]
    fn insert_positions_skip_array_commas_in_one_pass() {
        let sql = "INSERT INTO t(a, b) VALUES (ARRAY[1, 2], '2024-01-02'), ($1, $2)";
        let insert = |index: usize, name: &str| ParamContext::Insert {
            index,
            name: Some(name.into()),
        };
        assert_eq!(
            insert_literals(sql),
            vec![(17, insert(1, "b"), "2024-01-02".to_string())]
        );
        assert_eq!(
            param_hints(sql, "default").unwrap().contexts,
            vec![(1, insert(0, "a")), (2, insert(1, "b"))]
        );
        // A bulk insert's values are found in one pass over it.
        let rows = 20_000;
        let bulk = format!(
            "INSERT INTO t (a, b) VALUES {}",
            vec!["('x', ARRAY['y', 'z'])"; rows].join(", ")
        );
        let literals = insert_literals(&bulk);
        assert_eq!(literals.len(), rows);
        assert!(
            literals
                .iter()
                .all(|(_, c, v)| *c == insert(0, "a") && v == "x")
        );
        assert_eq!(insert_values_rows(&bulk), Some(rows as u64));
    }

    #[test]
    fn array_agg_keeps_nulls() {
        assert_eq!(
            spark("SELECT array_agg(x), ARRAY_AGG(DISTINCT f(y, z)) FILTER (WHERE y > 0) FROM t"),
            "SELECT (CASE WHEN size(array_agg(x RESPECT NULLS)) = 0 THEN NULL ELSE array_agg(x RESPECT NULLS) END), \
             (CASE WHEN size(ARRAY_AGG(DISTINCT f(y, z) RESPECT NULLS) FILTER (WHERE y > 0)) = 0 THEN NULL \
             ELSE ARRAY_AGG(DISTINCT f(y, z) RESPECT NULLS) FILTER (WHERE y > 0) END) FROM t"
        );
        let error = translate(
            "SELECT array_agg(x ORDER BY y) FROM t",
            &NoParams,
            "default",
        )
        .unwrap_err();
        assert_eq!(error.code, crate::error::code::FEATURE_NOT_SUPPORTED);
    }

    #[test]
    fn public_names_the_schema_only_where_a_relation_is_named() {
        assert_eq!(
            spark("SELECT public.id FROM (SELECT 1 AS id) AS public"),
            "SELECT public.id FROM (SELECT 1 AS id) AS public"
        );
        assert_eq!(
            spark(
                "SELECT public.t.a FROM public.t, public.u JOIN public.v ON true WHERE x IN (SELECT 1 FROM public.w)"
            ),
            "SELECT `default`.t.a FROM `default`.t, `default`.u JOIN `default`.v ON true WHERE x IN (SELECT 1 FROM `default`.w)"
        );
        assert_eq!(
            spark("INSERT INTO public.t SELECT * FROM public.s"),
            "INSERT INTO `default`.t SELECT * FROM `default`.s"
        );
        assert_eq!(
            spark("CREATE TABLE IF NOT EXISTS public.t (a int)"),
            "CREATE TABLE IF NOT EXISTS `default`.t (a INT)"
        );
    }

    #[test]
    fn unquoted_aliases_fold_to_lower_case() {
        assert_eq!(
            spark(r#"SELECT 1 AS MixedName, 2 AS "Kept", x AS Y FROM t AS T1"#),
            "SELECT 1 AS mixedname, 2 AS `Kept`, x AS y FROM t AS t1"
        );
    }

    #[test]
    fn returning_fails_only_as_a_clause() {
        assert_eq!(
            spark("INSERT INTO t SELECT a AS returning FROM src"),
            "INSERT INTO t SELECT a AS returning FROM src"
        );
        for sql in [
            "INSERT INTO t VALUES (1) RETURNING *",
            "WITH x AS (DELETE FROM t RETURNING id) SELECT * FROM x",
            "UPDATE t SET a = 1 RETURNING a AS returning",
        ] {
            let error = translate(sql, &NoParams, "default").unwrap_err();
            assert_eq!(
                error.code,
                crate::error::code::FEATURE_NOT_SUPPORTED,
                "{sql}"
            );
        }
    }

    #[test]
    fn nesting_and_length_are_bounded() {
        let deep_arrays = format!("SELECT {}1{}", "ARRAY[".repeat(300), "]".repeat(300));
        let deep_parens = format!("SELECT {}1{}", "(".repeat(300), ")".repeat(300));
        for sql in [deep_arrays, deep_parens] {
            let error = translate(&sql, &NoParams, "default").unwrap_err();
            assert_eq!(error.code, "54001");
        }
        let nested = format!("SELECT {}1{}", "ARRAY[".repeat(100), "]".repeat(100));
        assert!(translate(&nested, &NoParams, "default").is_ok());
        // A parameter repeated until the statement would exceed its limit.
        let params = vec!["'xxxxxxxxxx'".to_string()];
        let sql = format!("SELECT {}", vec!["$1"; 100].join(", "));
        assert!(translate_within(&sql, &params, "default", &HashMap::new(), 2000).is_ok());
        let error = translate_within(&sql, &params, "default", &HashMap::new(), 1000).unwrap_err();
        assert_eq!(error.code, "54000");
    }

    fn fails(sql: &str) -> PgError {
        translate(sql, &NoParams, "default").unwrap_err()
    }

    #[test]
    fn typed_strings_are_read_as_postgresql_reads_them() {
        // bytea's escapes give their bytes, and an array's text its elements.
        assert_eq!(
            spark(r"SELECT '\x00ff'::bytea, '{1,2,NULL}'::int[], '{}'::text[]"),
            "SELECT X'00FF'::BINARY, array(1, 2, CAST(NULL AS INT))::ARRAY<INT>, \
             CAST(array() AS ARRAY<STRING>)::ARRAY<STRING>"
        );
        assert_eq!(
            spark(r"SELECT CAST('\001\\' AS bytea), bytea '\x41'"),
            "SELECT CAST(X'015C' AS BINARY), CAST(X'41' AS BINARY)"
        );
        // Typed literals PostgreSQL writes, with or without a time zone.
        assert_eq!(
            spark(
                "SELECT TIMESTAMPTZ '2024-01-02 03:04:05+02', TIMESTAMP WITH TIME ZONE '2024-01-02 03:04:05', \
                 timestamp '2024-01-02 03:04', date 'today', '5'::int"
            ),
            "SELECT CAST(TIMESTAMP '2024-01-02 01:04:05.000000+00:00' AS TIMESTAMP), \
             CAST(CAST(TIMESTAMP_NTZ '2024-01-02 03:04:05.000000' AS TIMESTAMP) AS TIMESTAMP), \
             CAST(TIMESTAMP_NTZ '2024-01-02 03:04:00.000000' AS TIMESTAMP_NTZ), \
             CAST(current_date() AS DATE), 5::INT"
        );
        // What PostgreSQL refuses fails, rather than becoming NULL.
        for (sql, code) in [
            ("SELECT 'not an integer'::int", "22P02"),
            ("SELECT CAST('2024-13-01' AS date)", "22008"),
            ("SELECT '{1,x}'::int[]", "22P02"),
            ("SELECT 'maybe'::boolean", "22P02"),
        ] {
            let error = fails(sql);
            assert!(
                error.code == code || error.code.starts_with("22"),
                "{sql}: {error:?}"
            );
        }
    }

    #[test]
    fn numerics_keep_their_digits_and_refuse_what_decimals_cannot_hold() {
        assert_eq!(
            spark(
                "SELECT CAST(0.0000000000000000001 AS numeric), '1.25'::numeric, 2::numeric, x::numeric"
            ),
            "SELECT CAST('0.0000000000000000001' AS DECIMAL(19,19)), CAST('1.25' AS DECIMAL(3,2)), \
             CAST('2' AS DECIMAL(1,0)), x::DECIMAL(38,18)"
        );
        let params = vec!["CAST('0.0000000000000000001' AS DECIMAL(19,19))".to_string()];
        assert_eq!(
            translate("SELECT $1::numeric", &params, "default")
                .unwrap()
                .sql,
            "SELECT CAST('0.0000000000000000001' AS DECIMAL(19,19))"
        );
        assert_eq!(spark("SELECT x::numeric(10,2)"), "SELECT x::DECIMAL(10,2)");
        for sql in [
            "SELECT x::numeric(60,40)",
            "SELECT CAST(x AS decimal(5,6))",
            "CREATE TABLE t (a numeric(39))",
            "SELECT 1234567890123456789012345678901234567890::numeric",
        ] {
            assert_eq!(
                fails(sql).code,
                crate::error::code::FEATURE_NOT_SUPPORTED,
                "{sql}"
            );
        }
        // A constant integer cast stays a constant, as Spark's round needs its scale to be.
        assert_eq!(
            spark("SELECT ROUND(CAST(x AS NUMERIC), CAST(1 AS INTEGER))"),
            "SELECT ROUND(CAST(x AS DECIMAL(38,18)), 1)"
        );
    }

    #[test]
    fn epoch_and_day_of_week_keep_postgresql_s_meaning() {
        assert_eq!(
            spark(
                "SELECT date_part('epoch', INTERVAL '1 day'), EXTRACT(EPOCH FROM '1 mon'::interval)"
            ),
            "SELECT CAST('86400.000000' AS DOUBLE), CAST('2592000.000000' AS DOUBLE)"
        );
        assert_eq!(
            fails("SELECT EXTRACT(EPOCH FROM x::interval) FROM t").code,
            crate::error::code::FEATURE_NOT_SUPPORTED
        );
        assert_eq!(
            spark("SELECT EXTRACT(DOW FROM d), date_part('isodow', d) FROM t"),
            "SELECT (extract(DOW FROM d) - 1), extract(DOW_ISO FROM d) FROM t"
        );
    }

    #[test]
    fn subscripts_count_from_one_and_empty_arrays_hold_nothing() {
        assert_eq!(
            spark("SELECT (ARRAY[10,20])[1], a[i], m['k'], x::int[], b[1][2] FROM t"),
            "SELECT try_element_at((array(10,20)), 1), (CASE WHEN (i) >= 1 THEN try_element_at(a, i) END), \
             m['k'], x::ARRAY<INT>, try_element_at(try_element_at(b, 1), 2) FROM t"
        );
        assert_eq!(
            spark("CREATE TABLE t (a int[], b text ARRAY)"),
            "CREATE TABLE t (a ARRAY<INT>, b ARRAY<STRING>)"
        );
        assert_eq!(
            spark("SELECT * FROM t WHERE id <> ALL($$ {} $$::int[])"),
            "SELECT * FROM t WHERE (CASE WHEN size(CAST(array() AS ARRAY<INT>)::ARRAY<INT>) = 0 THEN true \
             ELSE NOT array_contains(CAST(array() AS ARRAY<INT>)::ARRAY<INT>, id) END)"
        );
        assert_eq!(
            fails("SELECT a[1:2] FROM t").code,
            crate::error::code::FEATURE_NOT_SUPPORTED
        );
    }

    #[test]
    fn functions_spark_means_differently_keep_postgresql_s_meaning() {
        assert_eq!(
            spark(
                "SELECT log(x), log(2, x), trunc(x), trunc(x, 1), trunc(x, -2), trunc(d, 'MM') FROM t"
            ),
            "SELECT log10(x), log(2, x), \
             round(CASE WHEN x % 1 = 0 OR isnan(x % 1) THEN x ELSE x - x % 1 END, 0), \
             round(CASE WHEN x % 0.1 = 0 OR isnan(x % 0.1) THEN x ELSE x - x % 0.1 END, 1), \
             round(CASE WHEN x % 100 = 0 OR isnan(x % 100) THEN x ELSE x - x % 100 END, -2), \
             trunc(d, 'MM') FROM t"
        );
        assert_eq!(
            spark("SELECT to_timestamp(1700000000), concat(a, NULL, 'b') FROM t"),
            "SELECT timestamp_seconds(1700000000), concat_ws('', a, NULL, 'b') FROM t"
        );
        assert_eq!(
            spark("SELECT to_char(d, 'YYYY-MM-DD'), to_char(d, 'FMDay, DD Mon') FROM t"),
            "SELECT concat(date_format(d, 'yyyy'), '-', date_format(d, 'MM'), '-', date_format(d, 'dd')), \
             concat(date_format(d, 'EEEE'), ', ', date_format(d, 'dd'), ' ', date_format(d, 'MMM')) FROM t"
        );
        assert_eq!(
            spark("SELECT to_char(d, 'Day') FROM t"),
            "SELECT rpad(date_format(d, 'EEEE'), 9, ' ') FROM t"
        );
        assert_eq!(
            spark_parse_pattern("YYYY-MM-DD\"T\"HH24:MI:SS").unwrap(),
            "yyyy-MM-dd'T'HH:mm:ss"
        );
        assert_eq!(
            spark(r"SELECT regexp_replace(s, '(a)(b)', '\2\1$', 'g') FROM t"),
            r"SELECT regexp_replace(s, '(a)(b)', '$2$1\\$') FROM t"
        );
        for sql in [
            "SELECT regexp_replace(s, 'a', 'b') FROM t",
            "SELECT regexp_matches(s, 'a') FROM t",
            "SELECT age(ts) FROM t",
            "SELECT to_char(n, '999D99') FROM t",
            "SELECT to_char(d, 'IW') FROM t",
            "SELECT to_date(s, f) FROM t",
            "SELECT trunc(x, n) FROM t",
        ] {
            assert_eq!(
                fails(sql).code,
                crate::error::code::FEATURE_NOT_SUPPORTED,
                "{sql}"
            );
        }
    }

    #[test]
    fn comments_on_tables_and_columns_pass_to_lakeserve() {
        assert_eq!(
            spark("COMMENT ON TABLE public.t IS 'orders'"),
            "COMMENT ON TABLE `default`.t IS 'orders'"
        );
        assert_eq!(
            spark("COMMENT ON COLUMN public.t.\"Id\" IS NULL"),
            "COMMENT ON COLUMN `default`.t.`Id` IS NULL"
        );
        assert_eq!(
            fails("COMMENT ON INDEX i IS 'x'").code,
            crate::error::code::FEATURE_NOT_SUPPORTED
        );
        let error = fails("CREATE LOCAL TEMPORARY TABLE x (a int)");
        assert_eq!(error.code, crate::error::code::FEATURE_NOT_SUPPORTED);
        assert_eq!(
            error.message,
            "temporary tables are not supported by Lakeserve"
        );
    }

    #[test]
    fn malformed_column_lists_are_syntax_errors() {
        for sql in [
            "CREATE TABLE t (, a int)",
            "CREATE TABLE t (a int,, b int)",
            "CREATE TABLE t (a int,)",
            "CREATE TABLE t (a int CONSTRAINT)",
            "ALTER TABLE t ADD COLUMN a int CONSTRAINT",
            "ALTER TABLE t ADD COLUMN a int COLLATE",
            "CREATE TABLE t (a int CHECK)",
        ] {
            assert_eq!(fails(sql).code, crate::error::code::SYNTAX_ERROR, "{sql}");
        }
    }

    #[test]
    fn statements_are_bounded_in_tokens_and_inferred_in_one_pass() {
        let huge = format!("SELECT {}", "1,".repeat(crate::lexer::MAX_TOKENS));
        assert_eq!(
            fails(&huge).code,
            crate::error::code::PROGRAM_LIMIT_EXCEEDED
        );
        // A wide IN list and a wide VALUES tuple are inferred without rescanning them.
        let n = 60_000;
        let list = (1..=n)
            .map(|i| format!("${}", i))
            .collect::<Vec<_>>()
            .join(", ");
        let started = std::time::Instant::now();
        let hints =
            param_hints(&format!("SELECT * FROM t WHERE id IN ({list})"), "default").unwrap();
        assert_eq!(hints.contexts.len(), n);
        let hints = param_hints(&format!("INSERT INTO t VALUES ({list})"), "default").unwrap();
        assert_eq!(hints.contexts.len(), n);
        assert!(started.elapsed() < std::time::Duration::from_secs(5));
    }

    #[test]
    fn prefixed_strings_translate_to_their_values() {
        assert_eq!(
            spark(r"SELECT N'x', E'\xC3\xA9', U&'d!0061t!+000061' UESCAPE '!'"),
            "SELECT 'x', 'é', 'data'"
        );
        assert_eq!(spark(r#"SELECT 1 AS U&"\0041b""#), "SELECT 1 AS `Ab`");
    }
    #[test]
    fn rewrites_take_their_operands_whole_and_once() {
        // A constant interval is folded only when it is the whole operand.
        for sql in [
            "SELECT EXTRACT(EPOCH FROM '1 day'::interval + '2 days'::interval)",
            "SELECT EXTRACT(EPOCH FROM ('1 day'::interval) + '2 days'::interval)",
        ] {
            assert_eq!(
                fails(sql).code,
                crate::error::code::FEATURE_NOT_SUPPORTED,
                "{sql}"
            );
        }
        // A parameter, cast or not; at Describe it is NULL.
        let three_days =
            vec!["make_interval(0, 0, 0, 3, 0, 0, CAST('0.000000' AS DECIMAL(8,6)))".to_string()];
        let null = vec!["CAST(NULL AS INTERVAL)".to_string()];
        for sql in [
            "SELECT EXTRACT(EPOCH FROM $1)",
            "SELECT EXTRACT(EPOCH FROM $1::interval)",
            "SELECT EXTRACT(EPOCH FROM CAST($1 AS interval))",
            "SELECT date_part('epoch', ($1::interval))",
        ] {
            assert_eq!(
                translate(sql, &three_days, "default").unwrap().sql,
                "SELECT CAST('259200.000000' AS DOUBLE)",
                "{sql}"
            );
            assert_eq!(
                translate(sql, &null, "default").unwrap().sql,
                "SELECT CAST(NULL AS DOUBLE)",
                "{sql}"
            );
        }
        // A parameter's subscripts count from one.
        assert_eq!(
            translate(
                "SELECT $1[1], $1[i] FROM t",
                &vec!["array(10, 20)".to_string()],
                "default"
            )
            .unwrap()
            .sql,
            "SELECT try_element_at(array(10, 20), 1), \
             (CASE WHEN (i) >= 1 THEN try_element_at(array(10, 20), i) END) FROM t"
        );
        // An operand that an operator would bind is in parentheses, and one whose value changes
        // from one evaluation to the next is evaluated once.
        assert_eq!(
            spark("SELECT trunc(1 + 1.9), floor(-x) FROM t"),
            "SELECT round(CASE WHEN (1 + 1.9) % 1 = 0 OR isnan((1 + 1.9) % 1) THEN 1 + 1.9 \
             ELSE (1 + 1.9) - (1 + 1.9) % 1 END, 0), \
             round(CASE WHEN (-x) % 1 = 0 OR isnan((-x) % 1) THEN -x \
             WHEN (-x) % 1 < 0 THEN (-x) - (-x) % 1 - 1 ELSE (-x) - (-x) % 1 END, 0) FROM t"
        );
        assert_eq!(
            spark("SELECT trunc(random() * 10)"),
            "SELECT element_at(transform(array(random() * 10), pg_x -> \
             round(CASE WHEN pg_x % 1 = 0 OR isnan(pg_x % 1) THEN pg_x ELSE pg_x - pg_x % 1 END, 0)), 1)"
        );
        // An interval times an integer is one interval.
        assert_eq!(
            spark(
                "SELECT ts + 2 * INTERVAL '1 MONTH', INTERVAL '1 day' * 3, x / INTERVAL '1 day' * 2 FROM t"
            ),
            "SELECT ts + CAST(make_interval(0, 2, 0, 0, 0, 0, CAST('0.000000' AS DECIMAL(8,6))) AS INTERVAL), \
             CAST(make_interval(0, 0, 0, 3, 0, 0, CAST('0.000000' AS DECIMAL(8,6))) AS INTERVAL), \
             x / CAST(make_interval(0, 0, 0, 1, 0, 0, CAST('0.000000' AS DECIMAL(8,6))) AS INTERVAL) * 2 FROM t"
        );
        assert_eq!(
            spark("SELECT a[CAST(random() * 3 AS int) + 1] FROM t"),
            "SELECT element_at(transform(array(CAST(random() * 3 AS INT) + 1), pg_x -> \
             (CASE WHEN (pg_x) >= 1 THEN try_element_at(a, pg_x) END)), 1) FROM t"
        );
        // A number with an exponent keeps its digits as a numeric.
        assert_eq!(
            spark("SELECT 1e-19::numeric, CAST(1.5E3 AS numeric), 2.5e-1::decimal"),
            "SELECT CAST('0.0000000000000000001' AS DECIMAL(19,19)), CAST('1500' AS DECIMAL(4,0)), \
             CAST('0.25' AS DECIMAL(2,2))"
        );
        for sql in ["SELECT 1e300::numeric", "SELECT 1e-39::numeric"] {
            assert_eq!(
                fails(sql).code,
                crate::error::code::FEATURE_NOT_SUPPORTED,
                "{sql}"
            );
        }
    }

    #[test]
    fn repeated_operands_are_bounded_before_they_are_built() {
        let x = format!("'{}'", "x".repeat(1500));
        for sql in [
            format!("SELECT to_char({x}, 'YYYY MM DD HH24 MI SS YYYY MM DD HH24 MI SS')"),
            format!("SELECT to_timestamp({x}, 'YYYY')"),
            format!("SELECT EXTRACT(EPOCH FROM {x})"),
            format!("SELECT trunc({x})"),
            format!("SELECT a[{x} || 'y'] FROM t"),
            format!("SELECT 1 = ANY(array_remove(a, {x})) FROM t"),
        ] {
            assert_eq!(
                translate_within(&sql, &NoParams, "default", &HashMap::new(), 2900)
                    .unwrap_err()
                    .code,
                "54000",
                "{sql}"
            );
            assert!(translate(&sql, &NoParams, "default").is_ok(), "{sql}");
        }
        // Nested subscripts of computed indexes would double at each level.
        let nested = format!("SELECT {}", "a[1 + ".repeat(200) + "1" + &"]".repeat(200));
        assert_eq!(
            translate_within(&nested, &NoParams, "default", &HashMap::new(), 1 << 20)
                .unwrap_err()
                .code,
            "54000"
        );
    }

    #[test]
    fn templates_of_any_text_translate_or_fail_without_panicking() {
        let pieces = [
            "é", "😀", "M", "MM", "F", "FM", "Y", "T", "TH", "th", "\"", "\\", "D", "a", "HH", " ",
        ];
        for a in pieces {
            for b in pieces {
                for c in pieces {
                    let format = format!("{a}{b}{c}");
                    let _ = pg_template(&format);
                    let _ = to_char("d", &format);
                    let _ = spark_parse_pattern(&format);
                    let _ = translate(
                        &format!("SELECT to_char(d, {}) FROM t", spark_string(&format)),
                        &NoParams,
                        "default",
                    );
                }
            }
        }
        assert_eq!(
            spark("SELECT to_char(d, 'Mé YYYY') FROM t"),
            "SELECT concat('Mé ', date_format(d, 'yyyy')) FROM t"
        );
    }

    #[test]
    fn interval_literals_are_read_as_postgresql_reads_them() {
        let day =
            "CAST(make_interval(0, 0, 0, 1, 0, 0, CAST('0.000000' AS DECIMAL(8,6))) AS INTERVAL)";
        assert_eq!(spark("SELECT INTERVAL '1 day'"), format!("SELECT {day}"));
        assert_eq!(
            spark(
                "SELECT INTERVAL '1 year 2 months 3 days 04:05:06.789', interval '3 days 04:05:06'"
            ),
            "SELECT CAST(make_interval(0, 14, 0, 3, 4, 5, CAST('6.789000' AS DECIMAL(8,6))) AS INTERVAL), \
             CAST(make_interval(0, 0, 0, 3, 4, 5, CAST('6.000000' AS DECIMAL(8,6))) AS INTERVAL)"
        );
        // Fields after the string are Spark's to read.
        assert_eq!(
            spark("SELECT INTERVAL '1' DAY, INTERVAL '1-2' YEAR TO MONTH"),
            "SELECT INTERVAL '1' DAY, INTERVAL '1-2' YEAR TO MONTH"
        );
        assert_eq!(
            fails("SELECT INTERVAL 'not an interval'").code,
            crate::error::code::INVALID_DATETIME_FORMAT
        );
    }

    #[test]
    fn explain_options_map_to_lakeserve_s_or_fail() {
        for (sql, expected) in [
            ("EXPLAIN (VERBOSE) SELECT 1", "EXPLAIN VERBOSE SELECT 1"),
            (
                "EXPLAIN (ANALYZE, VERBOSE true, COSTS off, FORMAT TEXT) SELECT 1",
                "EXPLAIN ANALYZE SELECT 1",
            ),
            (
                "EXPLAIN (ANALYZE false, BUFFERS false, TIMING off) SELECT 1",
                "EXPLAIN SELECT 1",
            ),
            (
                "EXPLAIN ANALYZE VERBOSE SELECT 1",
                "EXPLAIN ANALYZE SELECT 1",
            ),
            ("EXPLAIN VERBOSE SELECT 1", "EXPLAIN VERBOSE SELECT 1"),
            ("EXPLAIN EXTENDED SELECT 1", "EXPLAIN EXTENDED SELECT 1"),
            (
                "EXPLAIN (VERBOSE) SELECT * FROM public.t WHERE x = 'a'",
                "EXPLAIN VERBOSE SELECT * FROM `default`.t WHERE x = 'a'",
            ),
        ] {
            assert_eq!(spark(sql), expected, "{sql}");
        }
        for (sql, code) in [
            ("EXPLAIN (VERBOSE, FORMAT JSON) SELECT 1", "0A000"),
            (
                "EXPLAIN (FORMAT JSON, ANALYZE false, VERBOSE true, COSTS false, BUFFERS false, SETTINGS false, SUMMARY false) SELECT 1",
                "0A000",
            ),
            ("EXPLAIN (FORMAT XML) SELECT 1", "0A000"),
            ("EXPLAIN (BUFFERS) SELECT 1", "0A000"),
            ("EXPLAIN (GENERIC_PLAN) SELECT 1", "0A000"),
            ("EXPLAIN (FORMAT CSV) SELECT 1", "22023"),
            ("EXPLAIN (VERBOSE maybe) SELECT 1", "22023"),
            ("EXPLAIN (NOPE) SELECT 1", "42601"),
        ] {
            assert_eq!(fails(sql).code, code, "{sql}");
        }
    }

    #[test]
    fn substring_of_a_pattern_is_a_match() {
        assert_eq!(
            spark("SELECT substring(s FROM 'fillfactor=([0-9]*)'), substring(s, 'b.') FROM t"),
            "SELECT (CASE WHEN s RLIKE 'fillfactor=([0-9]*)' THEN regexp_extract(s, 'fillfactor=([0-9]*)', 1) END), \
             (CASE WHEN s RLIKE 'b.' THEN regexp_extract(s, 'b.', 0) END) FROM t"
        );
        assert_eq!(
            spark("SELECT substring(a || b FROM '(?:x)y') FROM t"),
            "SELECT (CASE WHEN (a || b) RLIKE '(?:x)y' THEN regexp_extract(a || b, '(?:x)y', 0) END) FROM t"
        );
        assert_eq!(
            translate(
                "SELECT substring(s FROM $1) FROM t",
                &vec!["'a(b)'".to_string()],
                "default"
            )
            .unwrap()
            .sql,
            "SELECT (CASE WHEN s RLIKE 'a(b)' THEN regexp_extract(s, 'a(b)', 1) END) FROM t"
        );
        // A position stays Spark's.
        assert_eq!(
            spark("SELECT substring(s FROM 2 FOR 3), substring(s, 2), substring(s FROM n) FROM t"),
            "SELECT substring(s FROM 2 FOR 3), substring(s, 2), substring(s FROM n) FROM t"
        );
        assert!(regex_has_group(r"a[(]b(c)"));
        assert!(!regex_has_group(r"a[(]b\(c\)"));
        assert!(!regex_has_group(r"[]()]x"));
        for sql in [
            "SELECT substring(s SIMILAR 'a%' ESCAPE '#') FROM t",
            "SELECT substring(s FROM 'a#\"b#\"%' FOR '#') FROM t",
        ] {
            assert_eq!(
                fails(sql).code,
                crate::error::code::FEATURE_NOT_SUPPORTED,
                "{sql}"
            );
        }
    }
    #[test]
    fn casts_to_text_write_postgresql_s_text() {
        assert_eq!(
            spark(
                "SELECT ts::text, CAST(a AS varchar(10)), x::int::text, 'abc'::text, \
                 INTERVAL '1 day'::text, a[1]::text, (a || b)::character varying, x::text[] FROM t"
            ),
            "SELECT pg_text(ts, CAST(ts AS STRING)), pg_text(a, CAST(a AS STRING)), \
             pg_text(x::INT, CAST(x::INT AS STRING)), 'abc'::STRING, \
             pg_text(CAST(make_interval(0, 0, 0, 1, 0, 0, CAST('0.000000' AS DECIMAL(8,6))) AS INTERVAL), \
             CAST(CAST(make_interval(0, 0, 0, 1, 0, 0, CAST('0.000000' AS DECIMAL(8,6))) AS INTERVAL) AS STRING)), \
             pg_text(try_element_at(a, 1), CAST(try_element_at(a, 1) AS STRING)), \
             pg_text((a || b), CAST((a || b) AS STRING)), x::ARRAY<STRING> FROM t"
        );
        assert_eq!(
            spark("SELECT random()::text"),
            "SELECT element_at(transform(array(random()), pg_x -> pg_text(pg_x, CAST(pg_x AS STRING))), 1)"
        );
        // What other sessions evaluate keeps Spark's cast: they have no PostgreSQL text.
        for (sql, expected) in [
            (
                "CREATE VIEW v AS SELECT ts::text FROM t",
                "CREATE VIEW v AS select ts::STRING FROM t",
            ),
            (
                "CREATE TABLE d (a STRING DEFAULT now()::text)",
                "CREATE TABLE d (a STRING DEFAULT now()::STRING)",
            ),
            (
                "ALTER TABLE t ALTER COLUMN a SET DEFAULT now()::text",
                "ALTER TABLE t ALTER COLUMN a SET DEFAULT now()::STRING",
            ),
            (
                "CREATE TEMP VIEW v AS SELECT ts::text FROM t",
                "CREATE TEMP VIEW v AS select pg_text(ts, CAST(ts AS STRING)) FROM t",
            ),
        ] {
            assert_eq!(spark(sql), expected, "{sql}");
        }
    }
}
