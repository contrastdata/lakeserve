use std::fmt;

use chumsky::error::{Rich, RichReason};
use lakeserve_common::error::CommonError;
use lakeserve_common::error_condition::condition_message;
use lakeserve_sql_parser::span::TokenSpan;
use thiserror::Error;

pub type SqlResult<T> = Result<T, SqlError>;

#[derive(Debug, Error)]
pub enum SqlError {
    #[error("error in SQL parser: {0}")]
    SqlParserError(String),
    #[error("missing argument: {0}")]
    MissingArgument(String),
    #[error("invalid argument: {0}")]
    InvalidArgument(String),
    #[error("not implemented: {0}")]
    NotImplemented(String),
    #[error("not supported: {0}")]
    NotSupported(String),
    #[error("internal error: {0}")]
    InternalError(String),
    #[error("analysis error: {0}")]
    AnalysisError(String),
}

impl SqlError {
    pub fn todo(message: impl Into<String>) -> Self {
        SqlError::NotImplemented(message.into())
    }

    pub fn unsupported(message: impl Into<String>) -> Self {
        SqlError::NotSupported(message.into())
    }

    pub fn missing(message: impl Into<String>) -> Self {
        SqlError::MissingArgument(message.into())
    }

    pub fn invalid(message: impl Into<String>) -> Self {
        SqlError::InvalidArgument(message.into())
    }

    pub fn analysis(message: impl Into<String>) -> Self {
        SqlError::AnalysisError(message.into())
    }

    /// The errors of a text that is a literal or the like, by their offsets in it.
    pub fn parser<T, S>(errors: Vec<Rich<'_, T, S>>) -> Self
    where
        T: fmt::Display,
        S: Into<TokenSpan> + Clone,
    {
        SqlError::SqlParserError(
            errors
                .into_iter()
                .map(|e| format!("{}", ParserErrorDisplay(&e)))
                .collect::<Vec<_>>()
                .join("; "),
        )
    }

    /// The first syntax error of the SQL text `input`, as Spark reports one.
    pub fn syntax<T, S>(input: &str, errors: Vec<Rich<'_, T, S>>) -> Self
    where
        T: fmt::Display,
        S: Into<TokenSpan> + Clone,
    {
        let Some(error) = errors.into_iter().next() else {
            return SqlError::InternalError("a syntax error without a reason".to_string());
        };
        let span: TokenSpan = error.span().clone().into();
        let reason = match error.reason() {
            RichReason::ExpectedFound { expected, .. } => match expected.as_slice() {
                [] => String::new(),
                expected => format!("expected {}", Alternatives(expected)),
            },
            RichReason::Custom(message) => message.to_string(),
        };
        SqlError::SqlParserError(syntax_error(input, &span, &reason))
    }
}

/// Spark's message for a syntax error at `span` of a text.
fn syntax_error(input: &str, span: &TokenSpan, reason: &str) -> String {
    let found = match input.get(span.start..span.end) {
        Some(found) if !found.is_empty() => format!("'{found}'"),
        _ => "end of input".to_string(),
    };
    let hint = match reason {
        "" => String::new(),
        reason => format!(": {reason}"),
    };
    let message = condition_message("PARSE_SYNTAX_ERROR", &[("error", &found), ("hint", &hint)]);
    let before = input.get(..span.start).unwrap_or(input);
    let line = before.matches('\n').count() + 1;
    let position = before.chars().rev().take_while(|c| *c != '\n').count();
    format!("{message} SQLSTATE: 42601 (line {line}, pos {position})")
}

/// What a parser expected: `a, b, or c`.
struct Alternatives<'e, T>(&'e [T]);

impl<T: fmt::Display> fmt::Display for Alternatives<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            [] => write!(f, "something else"),
            [item] => write!(f, "{item}"),
            [items @ .., last] => {
                for item in items {
                    write!(f, "{item}, ")?;
                }
                write!(f, "or {last}")
            }
        }
    }
}

impl From<CommonError> for SqlError {
    fn from(error: CommonError) -> Self {
        match error {
            CommonError::MissingArgument(message) => SqlError::MissingArgument(message),
            CommonError::InvalidArgument(message) => SqlError::InvalidArgument(message),
            CommonError::NotSupported(message) => SqlError::NotSupported(message),
            CommonError::InternalError(message) => SqlError::InternalError(message),
        }
    }
}

struct ParserErrorDisplay<'e, 'a, T, S>(&'e Rich<'a, T, S>);

impl<T, S> fmt::Display for ParserErrorDisplay<'_, '_, T, S>
where
    T: fmt::Display,
    S: Into<TokenSpan> + Clone,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fn write_span(f: &mut fmt::Formatter<'_>, span: &TokenSpan) -> fmt::Result {
            if !span.is_empty() {
                write!(f, " at {}:{}", span.start, span.end)?;
            }
            Ok(())
        }

        let Self(error) = self;
        let span: TokenSpan = error.span().clone().into();
        match error.reason() {
            RichReason::ExpectedFound { expected, found } => {
                write!(f, "found ")?;
                match found {
                    None if span.is_empty() => {
                        write!(f, "end of input")?;
                    }
                    // It is unclear why the found token can be `None` when
                    // the span is not empty. But we take care of this case here.
                    None => {
                        write!(f, "something")?;
                        write_span(f, &span)?;
                    }
                    Some(x) => {
                        write!(f, "{}", **x)?;
                        write_span(f, &span)?;
                    }
                }
                write!(f, " expected {}", Alternatives(expected))?;
            }
            RichReason::Custom(message) => {
                write!(f, "{message}")?;
                write_span(f, &span)?;
            }
        }
        for (label, span) in error.contexts() {
            write!(f, " in {label}")?;
            write_span(f, &span.clone().into())?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use crate::parser::parse_one_statement;

    #[test]
    fn syntax_errors_name_the_text_and_its_place() {
        for (sql, start, end) in [
            (
                "selec 1",
                "error in SQL parser: [PARSE_SYNTAX_ERROR] Syntax error at or near 'selec': \
                 expected ",
                ". SQLSTATE: 42601 (line 1, pos 0)",
            ),
            (
                "SELECT 'é',\n  a b c\nFROM t",
                "error in SQL parser: [PARSE_SYNTAX_ERROR] Syntax error at or near 'c': expected ",
                "(line 2, pos 6)",
            ),
            (
                "SELECT (1 +",
                "error in SQL parser: [PARSE_SYNTAX_ERROR] Syntax error at or near end of input: \
                 expected ",
                "(line 1, pos 11)",
            ),
        ] {
            let message = parse_one_statement(sql)
                .err()
                .map(|error| error.to_string());
            let message = message.unwrap_or_default();
            assert!(message.starts_with(start), "{message}");
            assert!(message.ends_with(end), "{message}");
        }
    }
}
