//! A lexer of PostgreSQL's SQL, as far as the endpoint needs one: to split a simple query into
//! its statements, to tell what a statement is, and to rewrite PostgreSQL's syntax into Spark's
//! without touching what lies in strings, quoted identifiers and comments.
//!
//! It follows PostgreSQL's rules with `standard_conforming_strings` on: a backslash in `'...'`
//! is an ordinary character, and `E'...'` takes escapes.

use std::borrow::Cow;

use crate::error::PgError;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Kind {
    Space,
    Comment,
    /// A keyword or an identifier without quotes.
    Word,
    /// `"..."`.
    QuotedIdent,
    /// `` `...` ``, a Spark identifier, which passes through.
    BacktickIdent,
    /// `'...'`, `E'...'`, `U&'...'` or `$tag$...$tag$`.
    String,
    /// `B'...'` or `X'...'`.
    BitString,
    Number,
    /// `$1`, `$2`...
    Param,
    Operator,
    LeftParen,
    RightParen,
    LeftBracket,
    RightBracket,
    Comma,
    Semicolon,
    Period,
    Colon,
    DoubleColon,
}

#[derive(Clone, Debug)]
pub(crate) struct Token<'a> {
    pub kind: Kind,
    /// The token as written.
    pub text: &'a str,
    /// Where the token starts in the statement, in bytes.
    pub start: usize,
}

impl Token<'_> {
    /// Whether the token is the keyword or unquoted identifier `word`, in any case.
    pub fn is(&self, word: &str) -> bool {
        self.kind == Kind::Word && self.text.eq_ignore_ascii_case(word)
    }

    /// Whether the token is space or a comment.
    pub fn is_trivia(&self) -> bool {
        matches!(self.kind, Kind::Space | Kind::Comment)
    }

    /// The value of a string, or the name of an identifier: an unquoted identifier folds to
    /// lower case, as in PostgreSQL. [`tokenize`] has checked that the value decodes.
    pub fn value(&self) -> Cow<'_, str> {
        match self.kind {
            Kind::Word => Cow::Owned(self.text.to_lowercase()),
            Kind::QuotedIdent | Kind::String => {
                Cow::Owned(decode(self.kind, self.text).unwrap_or_default())
            }
            Kind::BacktickIdent => Cow::Owned(unquote(self.text, '`')),
            _ => Cow::Borrowed(self.text),
        }
    }

    /// Whether the token names something: an identifier with or without quotes.
    pub fn is_identifier(&self) -> bool {
        matches!(
            self.kind,
            Kind::Word | Kind::QuotedIdent | Kind::BacktickIdent
        )
    }

    /// The number of a parameter, `$n`, which [`tokenize`] has checked is in `1..=65535`.
    pub fn param(&self) -> Option<usize> {
        if self.kind == Kind::Param {
            self.text[1..].parse().ok()
        } else {
            None
        }
    }
}

/// The most parameters a statement can have: the protocol counts them in 16 bits.
pub(crate) const MAX_PARAMS: usize = 65535;

/// The text between the quotes of `text`, with doubled quotes made single.
fn unquote(text: &str, quote: char) -> String {
    let inner = &text[1..text.len().saturating_sub(1)];
    let doubled = format!("{quote}{quote}");
    inner.replace(&doubled, &quote.to_string())
}

fn invalid_escape(message: impl Into<String>) -> PgError {
    PgError::new("22025", message)
}

fn invalid_encoding(message: impl Into<String>) -> PgError {
    PgError::new("22021", message)
}

/// The value of a string or quoted identifier written as `text`, or why PostgreSQL refuses it.
fn decode(kind: Kind, text: &str) -> Result<String, PgError> {
    let quote = if kind == Kind::QuotedIdent { '"' } else { '\'' };
    if let Some(rest) = text.strip_prefix("U&").or_else(|| text.strip_prefix("u&")) {
        let quoted = quoted_len(rest, quote, false, 0, "quoted string")?;
        let escape = unicode_escape_char(&rest[quoted..])?;
        return unicode_string_value(&unquote(&rest[..quoted], quote), escape);
    }
    if kind == Kind::QuotedIdent {
        return Ok(unquote(text, '"'));
    }
    if let Some(rest) = text.strip_prefix('$') {
        let tag_end = rest.find('$').map_or(0, |i| i + 2);
        return Ok(text[tag_end..text.len().saturating_sub(tag_end)].to_string());
    }
    if let Some(rest) = text.strip_prefix(['E', 'e']) {
        return escape_string_value(&rest[1..rest.len().saturating_sub(1)]);
    }
    if let Some(rest) = text.strip_prefix(['N', 'n']) {
        return Ok(unquote(rest, '\''));
    }
    Ok(unquote(text, '\''))
}

/// The escape character that `UESCAPE 'c'` after a Unicode string names, or `\`.
fn unicode_escape_char(suffix: &str) -> Result<char, PgError> {
    let suffix = suffix.trim_start();
    if suffix.is_empty() {
        return Ok('\\');
    }
    let literal = suffix
        .get(..7)
        .filter(|w| w.eq_ignore_ascii_case("uescape"))
        .map(|_| suffix[7..].trim_start())
        .ok_or_else(|| PgError::syntax("UESCAPE must be followed by a simple string literal"))?;
    let mut chars = literal.chars();
    match (chars.next(), chars.next(), chars.next(), chars.next()) {
        (Some('\''), Some(c), Some('\''), None)
            if !c.is_ascii_hexdigit() && !matches!(c, '+' | '\'' | '"') && !c.is_whitespace() =>
        {
            Ok(c)
        }
        _ => Err(PgError::syntax("invalid Unicode escape character")),
    }
}

/// Appends the code point `value` to `out`, combining a UTF-16 surrogate pair across escapes:
/// `pending` holds the first half of a pair.
fn push_code_point(out: &mut String, pending: &mut Option<u32>, value: u32) -> Result<(), PgError> {
    let value = match (pending.take(), value) {
        (Some(high), 0xDC00..=0xDFFF) => 0x10000 + ((high - 0xD800) << 10) + (value - 0xDC00),
        (Some(_), _) => return Err(invalid_escape("invalid Unicode surrogate pair")),
        (None, 0xD800..=0xDBFF) => {
            *pending = Some(value);
            return Ok(());
        }
        (None, 0xDC00..=0xDFFF) => return Err(invalid_escape("invalid Unicode surrogate pair")),
        (None, value) => value,
    };
    if value == 0 {
        return Err(invalid_encoding(
            "invalid Unicode escape value: text cannot hold the character U+0000",
        ));
    }
    let c = char::from_u32(value)
        .ok_or_else(|| invalid_escape(format!("invalid Unicode escape value {value:#X}")))?;
    out.push(c);
    Ok(())
}

/// Exactly `n` hexadecimal digits from `chars`, as a number.
fn hex_digits(chars: &mut std::iter::Peekable<std::str::Chars<'_>>, n: usize) -> Option<u32> {
    let mut value = 0u32;
    for _ in 0..n {
        let digit = chars.peek()?.to_digit(16)?;
        chars.next();
        value = value * 16 + digit;
    }
    Some(value)
}

/// The value of the inside of `E'...'`, with its backslash escapes and doubled quotes. Octal and
/// hexadecimal escapes give bytes, which together must be UTF-8, as PostgreSQL checks them.
fn escape_string_value(inner: &str) -> Result<String, PgError> {
    let mut bytes: Vec<u8> = Vec::with_capacity(inner.len());
    let mut unicode = String::new();
    let mut pending = None;
    let mut chars = inner.chars().peekable();
    let push_char = |bytes: &mut Vec<u8>, c: char| {
        let mut buf = [0u8; 4];
        bytes.extend_from_slice(c.encode_utf8(&mut buf).as_bytes());
    };
    while let Some(c) = chars.next() {
        if pending.is_some() && !(c == '\\' && matches!(chars.peek(), Some('u' | 'U'))) {
            return Err(invalid_escape("invalid Unicode surrogate pair"));
        }
        match c {
            '\'' => {
                // A doubled quote.
                chars.next();
                bytes.push(b'\'');
            }
            '\\' => {
                let Some(e) = chars.next() else { break };
                match e {
                    'b' => bytes.push(0x08),
                    'f' => bytes.push(0x0c),
                    'n' => bytes.push(b'\n'),
                    'r' => bytes.push(b'\r'),
                    't' => bytes.push(b'\t'),
                    'x' if chars.peek().is_some_and(char::is_ascii_hexdigit) => {
                        let mut value = 0u32;
                        for _ in 0..2 {
                            match chars.peek().and_then(|c| c.to_digit(16)) {
                                Some(d) => {
                                    value = value * 16 + d;
                                    chars.next();
                                }
                                None => break,
                            }
                        }
                        bytes.push(value as u8);
                    }
                    'u' | 'U' => {
                        let digits = if e == 'u' { 4 } else { 8 };
                        let value = hex_digits(&mut chars, digits)
                            .ok_or_else(|| invalid_escape("invalid Unicode escape"))
                            .map_err(|e| {
                                e.with_hint("Unicode escapes must be \\uXXXX or \\UXXXXXXXX.")
                            })?;
                        unicode.clear();
                        push_code_point(&mut unicode, &mut pending, value)?;
                        bytes.extend_from_slice(unicode.as_bytes());
                    }
                    '0'..='7' => {
                        let mut value = e.to_digit(8).unwrap_or(0);
                        for _ in 0..2 {
                            match chars.peek().and_then(|c| c.to_digit(8)) {
                                Some(d) => {
                                    value = value * 8 + d;
                                    chars.next();
                                }
                                None => break,
                            }
                        }
                        bytes.push(value as u8);
                    }
                    other => push_char(&mut bytes, other),
                }
            }
            other => push_char(&mut bytes, other),
        }
    }
    if pending.is_some() {
        return Err(invalid_escape("invalid Unicode surrogate pair"));
    }
    if bytes.contains(&0) {
        return Err(invalid_encoding(
            "invalid byte sequence for encoding \"UTF8\": 0x00",
        ));
    }
    String::from_utf8(bytes).map_err(|error| {
        let bytes = error.as_bytes();
        let at = error.utf8_error().valid_up_to();
        let len = error.utf8_error().error_len().unwrap_or(bytes.len() - at);
        invalid_encoding(format!(
            "invalid byte sequence for encoding \"UTF8\": {}",
            bytes[at..at + len]
                .iter()
                .map(|b| format!("0x{b:02x}"))
                .collect::<Vec<_>>()
                .join(" ")
        ))
    })
}

/// The value of `U&'...'` or `U&"..."` with its `\XXXX` and `\+XXXXXX` escapes, `\` being
/// `escape`.
fn unicode_string_value(inner: &str, escape: char) -> Result<String, PgError> {
    let mut out = String::with_capacity(inner.len());
    let mut pending = None;
    let mut chars = inner.chars().peekable();
    let invalid = || {
        invalid_escape("invalid Unicode escape").with_hint(format!(
            "Unicode escapes must be {escape}XXXX or {escape}+XXXXXX."
        ))
    };
    while let Some(c) = chars.next() {
        if c != escape {
            if pending.is_some() {
                return Err(invalid_escape("invalid Unicode surrogate pair"));
            }
            out.push(c);
            continue;
        }
        let digits = match chars.peek() {
            Some(&e) if e == escape => {
                if pending.is_some() {
                    return Err(invalid_escape("invalid Unicode surrogate pair"));
                }
                chars.next();
                out.push(escape);
                continue;
            }
            Some('+') => {
                chars.next();
                6
            }
            _ => 4,
        };
        let value = hex_digits(&mut chars, digits).ok_or_else(invalid)?;
        push_code_point(&mut out, &mut pending, value)?;
    }
    if pending.is_some() {
        return Err(invalid_escape("invalid Unicode surrogate pair"));
    }
    Ok(out)
}

fn is_word_start(c: char) -> bool {
    c.is_ascii_alphabetic() || c == '_' || !c.is_ascii()
}

fn is_word_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || c == '_' || c == '$' || !c.is_ascii()
}

fn is_operator_char(c: char) -> bool {
    "+-*/<>=~!@#%^&|?".contains(c)
}

fn unterminated(what: &str, start: usize) -> PgError {
    PgError::syntax(format!("unterminated {what} at position {}", start + 1))
}

/// The most tokens, space and comments included, that a statement may have: what reads a
/// statement holds a few words for each of its tokens, which must not grow without bound with
/// the statement.
pub(crate) const MAX_TOKENS: usize = 4_000_000;

/// The tokens of `sql`, space and comments included, so that they put together give `sql`.
pub(crate) fn tokenize(sql: &str) -> Result<Vec<Token<'_>>, PgError> {
    let bytes = sql.as_bytes();
    let mut tokens = Vec::new();
    let mut i = 0;
    while i < sql.len() {
        if tokens.len() >= MAX_TOKENS {
            return Err(PgError::new(
                crate::error::code::PROGRAM_LIMIT_EXCEEDED,
                format!("statement is too long: it has more than {MAX_TOKENS} tokens"),
            )
            .with_hint("split a bulk INSERT into several statements"));
        }
        let rest = &sql[i..];
        let Some(c) = rest.chars().next() else { break };
        let start = i;
        let (kind, len) = if c.is_whitespace() {
            let len = rest
                .find(|c: char| !c.is_whitespace())
                .unwrap_or(rest.len());
            (Kind::Space, len)
        } else if rest.starts_with("--") {
            (Kind::Comment, rest.find('\n').unwrap_or(rest.len()))
        } else if rest.starts_with("/*") {
            // Comments nest in PostgreSQL.
            let mut depth = 0usize;
            let mut j = 0;
            let mut end = None;
            while j < rest.len() {
                if rest[j..].starts_with("/*") {
                    depth += 1;
                    j += 2;
                } else if rest[j..].starts_with("*/") {
                    depth -= 1;
                    j += 2;
                    if depth == 0 {
                        end = Some(j);
                        break;
                    }
                } else {
                    j += rest[j..].chars().next().map_or(1, char::len_utf8);
                }
            }
            (
                Kind::Comment,
                end.ok_or_else(|| unterminated("/* comment", start))?,
            )
        } else if c == '\'' {
            (
                Kind::String,
                quoted_len(rest, '\'', false, start, "quoted string")?,
            )
        } else if (c == 'E' || c == 'e') && rest[1..].starts_with('\'') {
            (
                Kind::String,
                1 + quoted_len(&rest[1..], '\'', true, start, "quoted string")?,
            )
        } else if (rest.starts_with("U&'") || rest.starts_with("u&'")) && rest.len() > 2 {
            let len = 2 + quoted_len(&rest[2..], '\'', false, start, "quoted string")?;
            (Kind::String, len + uescape_len(&rest[len..]))
        } else if (rest.starts_with("U&\"") || rest.starts_with("u&\"")) && rest.len() > 2 {
            let len = 2 + quoted_len(&rest[2..], '"', false, start, "quoted identifier")?;
            (Kind::QuotedIdent, len + uescape_len(&rest[len..]))
        } else if matches!(c, 'B' | 'b' | 'X' | 'x' | 'N' | 'n') && rest[1..].starts_with('\'') {
            let kind = if matches!(c, 'N' | 'n') {
                Kind::String
            } else {
                Kind::BitString
            };
            (
                kind,
                1 + quoted_len(&rest[1..], '\'', false, start, "quoted string")?,
            )
        } else if c == '"' {
            (
                Kind::QuotedIdent,
                quoted_len(rest, '"', false, start, "quoted identifier")?,
            )
        } else if c == '`' {
            (
                Kind::BacktickIdent,
                quoted_len(rest, '`', false, start, "quoted identifier")?,
            )
        } else if c == '$' {
            let digits = rest[1..]
                .find(|c: char| !c.is_ascii_digit())
                .unwrap_or(rest.len() - 1);
            if digits > 0 {
                let number = &rest[1..1 + digits];
                if !number
                    .parse::<usize>()
                    .is_ok_and(|n| (1..=MAX_PARAMS).contains(&n))
                {
                    return Err(PgError::new(
                        crate::error::code::UNDEFINED_PARAMETER,
                        format!("there is no parameter ${number}"),
                    )
                    .with_hint(format!("parameters are numbered $1 to ${MAX_PARAMS}")));
                }
                (Kind::Param, 1 + digits)
            } else {
                let tag_len = rest[1..]
                    .find(|c: char| !is_word_char(c) || c == '$')
                    .unwrap_or(rest.len() - 1);
                let tag = &rest[..tag_len + 1];
                if rest[tag_len + 1..].starts_with('$')
                    && tag[1..].chars().next().is_none_or(is_word_start)
                {
                    let delimiter = &rest[..tag_len + 2];
                    let body = &rest[delimiter.len()..];
                    let end = body
                        .find(delimiter)
                        .ok_or_else(|| unterminated("dollar-quoted string", start))?;
                    (Kind::String, delimiter.len() + end + delimiter.len())
                } else {
                    (Kind::Operator, 1)
                }
            }
        } else if is_word_start(c) {
            let len = rest.find(|c: char| !is_word_char(c)).unwrap_or(rest.len());
            (Kind::Word, len)
        } else if c.is_ascii_digit()
            || (c == '.' && bytes.get(i + 1).is_some_and(u8::is_ascii_digit))
        {
            (Kind::Number, number_len(rest))
        } else if rest.starts_with("::") {
            (Kind::DoubleColon, 2)
        } else {
            match c {
                '(' => (Kind::LeftParen, 1),
                ')' => (Kind::RightParen, 1),
                '[' => (Kind::LeftBracket, 1),
                ']' => (Kind::RightBracket, 1),
                ',' => (Kind::Comma, 1),
                ';' => (Kind::Semicolon, 1),
                '.' => (Kind::Period, 1),
                ':' => (Kind::Colon, 1),
                c if is_operator_char(c) => (Kind::Operator, operator_len(rest)),
                c => (Kind::Operator, c.len_utf8()),
            }
        };
        let text = &sql[start..start + len];
        if matches!(kind, Kind::String | Kind::QuotedIdent)
            && text.starts_with(['E', 'e', 'U', 'u'])
        {
            decode(kind, text)?;
        }
        tokens.push(Token { kind, text, start });
        i += len;
    }
    Ok(tokens)
}

/// The length of the `UESCAPE 'c'` clause at the start of `text`, with the space before it, if
/// it starts with one.
fn uescape_len(text: &str) -> usize {
    let trimmed = text.trim_start();
    let space = text.len() - trimmed.len();
    let Some(after) = trimmed
        .get(..7)
        .filter(|w| w.eq_ignore_ascii_case("uescape"))
        .map(|_| &trimmed[7..])
        .filter(|after| !after.starts_with(is_word_char))
    else {
        return 0;
    };
    let literal = after.trim_start();
    let quoted = quoted_len(literal, '\'', false, 0, "quoted string").unwrap_or(0);
    if !literal.starts_with('\'') || quoted == 0 {
        // `decode` refuses the clause with its error.
        return space + 7 + (after.len() - literal.len());
    }
    space + 7 + (after.len() - literal.len()) + quoted
}

/// The length of the quoted token at the start of `text`, quoted by `quote`, which a doubled
/// quote does not end, nor with `backslash` an escaped one.
fn quoted_len(
    text: &str,
    quote: char,
    backslash: bool,
    start: usize,
    what: &str,
) -> Result<usize, PgError> {
    let mut chars = text.char_indices().skip(1).peekable();
    while let Some((j, c)) = chars.next() {
        if backslash && c == '\\' {
            chars.next();
        } else if c == quote {
            if chars.peek().is_some_and(|&(_, c)| c == quote) {
                chars.next();
            } else {
                return Ok(j + c.len_utf8());
            }
        }
    }
    Err(unterminated(what, start))
}

fn number_len(text: &str) -> usize {
    let b = text.as_bytes();
    if b.len() > 2 && b[0] == b'0' && matches!(b[1], b'x' | b'X' | b'o' | b'O' | b'b' | b'B') {
        return 2 + text[2..]
            .find(|c: char| !(c.is_ascii_hexdigit() || c == '_'))
            .unwrap_or(text.len() - 2);
    }
    let mut i = 0;
    while i < b.len() && (b[i].is_ascii_digit() || b[i] == b'_') {
        i += 1;
    }
    if i < b.len() && b[i] == b'.' && !(i + 1 < b.len() && b[i + 1] == b'.') {
        i += 1;
        while i < b.len() && (b[i].is_ascii_digit() || b[i] == b'_') {
            i += 1;
        }
    }
    if i < b.len() && (b[i] == b'e' || b[i] == b'E') {
        let mut j = i + 1;
        if j < b.len() && (b[j] == b'+' || b[j] == b'-') {
            j += 1;
        }
        if j < b.len() && b[j].is_ascii_digit() {
            while j < b.len() && b[j].is_ascii_digit() {
                j += 1;
            }
            i = j;
        }
    }
    i
}

/// The length of the operator at the start of `text`, by PostgreSQL's rules: it stops before a
/// comment, and a `+` or `-` cannot end an operator of more than one character unless it holds
/// one of `~ ! @ # % ^ & | ?`.
fn operator_len(text: &str) -> usize {
    let mut len = 0;
    for (j, c) in text.char_indices() {
        if !is_operator_char(c) || text[j..].starts_with("--") || text[j..].starts_with("/*") {
            break;
        }
        len = j + 1;
    }
    let len = len.max(1);
    let op = &text[..len];
    if len > 1 && !op.contains(['~', '!', '@', '#', '%', '^', '&', '|', '?']) {
        let trimmed = op.trim_end_matches(['+', '-']);
        if !trimmed.is_empty() {
            return trimmed.len();
        }
    }
    len
}

/// The statements of `sql`, split at its semicolons outside strings, quotes and comments, as
/// PostgreSQL splits a simple query; those that hold only space and comments are left out.
pub(crate) fn split_statements(sql: &str) -> Result<Vec<&str>, PgError> {
    let tokens = tokenize(sql)?;
    let mut statements = Vec::new();
    let mut start = 0;
    let mut meaningful = false;
    for token in &tokens {
        if token.kind == Kind::Semicolon {
            if meaningful {
                statements.push(sql[start..token.start].trim());
            }
            start = token.start + 1;
            meaningful = false;
        } else if !token.is_trivia() {
            meaningful = true;
        }
    }
    if meaningful {
        statements.push(sql[start..].trim());
    }
    Ok(statements)
}

/// The tokens of `sql` that are not space or comments.
pub(crate) fn significant(sql: &str) -> Result<Vec<Token<'_>>, PgError> {
    Ok(tokenize(sql)?
        .into_iter()
        .filter(|token| !token.is_trivia())
        .collect())
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use super::*;

    fn kinds(sql: &str) -> Vec<(Kind, &str)> {
        significant(sql)
            .unwrap()
            .into_iter()
            .map(|t| (t.kind, t.text))
            .collect()
    }

    #[test]
    fn statements_split_outside_strings_and_comments() {
        assert_eq!(
            split_statements("SELECT 'a;b'; SELECT \"x;\" -- ;\n; /* ; /* ; */ */ ; SELECT $$;$$")
                .unwrap(),
            vec!["SELECT 'a;b'", "SELECT \"x;\" -- ;", "SELECT $$;$$"]
        );
        assert!(split_statements("  ; -- nothing\n;").unwrap().is_empty());
        assert!(split_statements("SELECT 'open").is_err());
    }

    #[test]
    fn strings_and_identifiers_decode_as_postgres_reads_them() {
        let tokens =
            significant(r#"'it''s' E'a\nb\'c' 'a\b' $tag$x$y$tag$ "My ""T""" U&'\0041'"#).unwrap();
        let values: Vec<String> = tokens.iter().map(|t| t.value().into_owned()).collect();
        assert_eq!(
            values,
            vec!["it's", "a\nb'c", "a\\b", "x$y", "My \"T\"", "A"]
        );
        assert_eq!(tokens[4].kind, Kind::QuotedIdent);
    }

    #[test]
    fn operators_casts_and_parameters_are_tokens() {
        assert_eq!(
            kinds("a::text=-1 AND b<>$12 OR c !~* 'x'"),
            vec![
                (Kind::Word, "a"),
                (Kind::DoubleColon, "::"),
                (Kind::Word, "text"),
                (Kind::Operator, "="),
                (Kind::Operator, "-"),
                (Kind::Number, "1"),
                (Kind::Word, "AND"),
                (Kind::Word, "b"),
                (Kind::Operator, "<>"),
                (Kind::Param, "$12"),
                (Kind::Word, "OR"),
                (Kind::Word, "c"),
                (Kind::Operator, "!~*"),
                (Kind::String, "'x'"),
            ]
        );
        assert_eq!(kinds("1.5e-3 .5 1..2")[0], (Kind::Number, "1.5e-3"));
        assert_eq!(kinds("x.y")[1], (Kind::Period, "."));
    }

    #[test]
    fn prefixed_strings_decode_and_bad_ones_fail() {
        let value = |sql: &str| significant(sql).unwrap()[0].value().into_owned();
        assert_eq!(value("N'x'"), "x");
        assert_eq!(value("n'it''s'"), "it's");
        // Byte escapes make UTF-8 together.
        assert_eq!(value(r"E'\xC3\xA9'"), "é");
        assert_eq!(value(r"E'\303\251'"), "é");
        assert_eq!(value(r"E'\u00e9\U0001F600\uD83D\uDE00'"), "é😀😀");
        assert_eq!(value(r"E'\x'"), "x");
        assert_eq!(value(r"U&'d\0061t\+000061'"), "data");
        assert_eq!(value(r"U&'d!0061t!+000061!!' UESCAPE '!'"), "data!");
        assert_eq!(value(r"u&'\D83D\DE00'"), "😀");
        let ident = &significant(r#"U&"d\0061t\+000061" x"#).unwrap()[0];
        assert_eq!(ident.kind, Kind::QuotedIdent);
        assert_eq!(ident.value(), "data");
        let ident = &significant(r#"U&"a#0062" UESCAPE '#'"#).unwrap();
        assert_eq!(ident.len(), 1);
        assert_eq!(ident[0].value(), "ab");
        for (sql, code) in [
            (r"E'\xC3'", "22021"),
            (r"E'\xFF\xFE'", "22021"),
            (r"E'\0'", "22021"),
            (r"E'\x00'", "22021"),
            (r"E'\u0000'", "22021"),
            (r"U&'\0000'", "22021"),
            (r"E'\u12'", "22025"),
            (r"E'\uD83D'", "22025"),
            (r"U&'\DE00'", "22025"),
            (r"U&'\12'", "22025"),
            (r"U&'x' UESCAPE 'a'", "42601"),
            (r"U&'x' UESCAPE '+'", "42601"),
        ] {
            let error = significant(sql).unwrap_err();
            assert_eq!(error.code, code, "{sql}: {}", error.message);
        }
    }

    #[test]
    fn parameter_numbers_are_bounded() {
        assert_eq!(significant("$65535").unwrap()[0].param(), Some(65535));
        for sql in [
            "SELECT $0",
            "SELECT $65536",
            "SELECT $99999999999999999999999",
        ] {
            let error = significant(sql).unwrap_err();
            assert_eq!(error.code, crate::error::code::UNDEFINED_PARAMETER, "{sql}");
        }
    }
}
