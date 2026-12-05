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
    /// lower case, as in PostgreSQL.
    pub fn value(&self) -> Cow<'_, str> {
        match self.kind {
            Kind::Word => Cow::Owned(self.text.to_lowercase()),
            Kind::QuotedIdent => Cow::Owned(unquote(self.text, '"')),
            Kind::BacktickIdent => Cow::Owned(unquote(self.text, '`')),
            Kind::String => Cow::Owned(string_value(self.text)),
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

    /// The number of a parameter, `$n`.
    pub fn param(&self) -> Option<usize> {
        if self.kind == Kind::Param {
            self.text[1..].parse().ok()
        } else {
            None
        }
    }
}

/// The text between the quotes of `text`, with doubled quotes made single.
fn unquote(text: &str, quote: char) -> String {
    let inner = &text[1..text.len().saturating_sub(1)];
    let doubled = format!("{quote}{quote}");
    inner.replace(&doubled, &quote.to_string())
}

/// The value of a string token.
fn string_value(text: &str) -> String {
    if let Some(rest) = text.strip_prefix('$') {
        let tag_end = rest.find('$').map_or(0, |i| i + 2);
        return text[tag_end..text.len().saturating_sub(tag_end)].to_string();
    }
    if let Some(rest) = text.strip_prefix(['E', 'e']) {
        return escape_string_value(&rest[1..rest.len().saturating_sub(1)]);
    }
    if let Some(rest) = text.strip_prefix("U&").or_else(|| text.strip_prefix("u&")) {
        return unicode_string_value(&unquote(rest, '\''));
    }
    unquote(text, '\'')
}

/// The value of the inside of `E'...'`, with its backslash escapes and doubled quotes.
fn escape_string_value(inner: &str) -> String {
    let mut out = String::with_capacity(inner.len());
    let mut chars = inner.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '\'' => {
                // A doubled quote.
                chars.next();
                out.push('\'');
            }
            '\\' => {
                let Some(e) = chars.next() else { break };
                match e {
                    'b' => out.push('\u{8}'),
                    'f' => out.push('\u{c}'),
                    'n' => out.push('\n'),
                    'r' => out.push('\r'),
                    't' => out.push('\t'),
                    'x' => {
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
                        out.extend(char::from_u32(value));
                    }
                    'u' | 'U' => {
                        let digits = if e == 'u' { 4 } else { 8 };
                        let mut value = 0u32;
                        for _ in 0..digits {
                            match chars.peek().and_then(|c| c.to_digit(16)) {
                                Some(d) => {
                                    value = value * 16 + d;
                                    chars.next();
                                }
                                None => break,
                            }
                        }
                        out.extend(char::from_u32(value));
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
                        out.extend(char::from_u32(value));
                    }
                    other => out.push(other),
                }
            }
            other => out.push(other),
        }
    }
    out
}

/// The value of `U&'...'` with its `\XXXX` and `\+XXXXXX` escapes.
fn unicode_string_value(inner: &str) -> String {
    let mut out = String::with_capacity(inner.len());
    let mut chars = inner.chars().peekable();
    while let Some(c) = chars.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        let digits = match chars.peek() {
            Some('\\') => {
                chars.next();
                out.push('\\');
                continue;
            }
            Some('+') => {
                chars.next();
                6
            }
            _ => 4,
        };
        let mut value = 0u32;
        for _ in 0..digits {
            match chars.peek().and_then(|c| c.to_digit(16)) {
                Some(d) => {
                    value = value * 16 + d;
                    chars.next();
                }
                None => break,
            }
        }
        out.extend(char::from_u32(value));
    }
    out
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

/// The tokens of `sql`, space and comments included, so that they put together give `sql`.
pub(crate) fn tokenize(sql: &str) -> Result<Vec<Token<'_>>, PgError> {
    let bytes = sql.as_bytes();
    let mut tokens = Vec::new();
    let mut i = 0;
    while i < sql.len() {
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
            (
                Kind::String,
                2 + quoted_len(&rest[2..], '\'', false, start, "quoted string")?,
            )
        } else if (rest.starts_with("U&\"") || rest.starts_with("u&\"")) && rest.len() > 2 {
            (
                Kind::QuotedIdent,
                2 + quoted_len(&rest[2..], '"', false, start, "quoted identifier")?,
            )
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
        tokens.push(Token {
            kind,
            text: &sql[start..start + len],
            start,
        });
        i += len;
    }
    Ok(tokens)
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
}
