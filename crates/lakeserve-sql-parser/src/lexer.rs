use chumsky::container::OrderedSeq;
use chumsky::extra::ParserExtra;
use chumsky::input::{SliceInput, ValueInput};
use chumsky::prelude::{Input, any, choice, end, just, none_of, recursive};
use chumsky::{ConfigParser, IterParser, Parser};

use crate::options::ParserOptions;
use crate::token::{Keyword, Punctuation, StringStyle, Token};

fn word<'a, I, E>() -> impl Parser<'a, I, (Token<'a>, I::Span), E>
where
    I: Input<'a, Token = char> + ValueInput<'a> + SliceInput<'a, Slice = &'a str>,
    E: ParserExtra<'a, I> + 'a,
{
    // We allow all Unicode alphanumeric characters and the underscore character to be part of a
    // word. This implies that Unicode letters or digits are allowed in an unquoted identifier.
    any()
        .filter(|c: &char| c.is_alphanumeric() || *c == '_')
        .repeated()
        .at_least(1)
        .map_with(|(), e| {
            let keyword = Keyword::get(e.slice());
            (
                Token::Word {
                    raw: e.slice(),
                    keyword,
                },
                e.span(),
            )
        })
}

fn single_line_comment<'a, I, E>() -> impl Parser<'a, I, (Token<'a>, I::Span), E>
where
    I: Input<'a, Token = char> + ValueInput<'a> + SliceInput<'a, Slice = &'a str>,
    E: ParserExtra<'a, I> + 'a,
{
    just("--")
        .ignore_then(none_of("\n\r").repeated())
        .map_with(|(), e| (Token::SingleLineComment { raw: e.slice() }, e.span()))
}

fn multi_line_comment<'a, I, E>() -> impl Parser<'a, I, (Token<'a>, I::Span), E>
where
    I: Input<'a, Token = char> + ValueInput<'a> + SliceInput<'a, Slice = &'a str>,
    E: ParserExtra<'a, I> + 'a,
{
    recursive(|comment| {
        any()
            .and_is(just("/*").or(just("*/")).not())
            .ignored()
            .or(comment.ignored())
            .repeated()
            .delimited_by(just("/*"), just("*/"))
            .map_with(|(), e| (Token::MultiLineComment { raw: e.slice() }, e.span()))
    })
}

fn none_escape_text<'a, I, E, D>(delimiter: D) -> impl Parser<'a, I, (), E>
where
    I: Input<'a, Token = char> + ValueInput<'a> + SliceInput<'a, Slice = &'a str>,
    E: ParserExtra<'a, I> + 'a,
    D: OrderedSeq<'a, char> + Clone,
{
    any()
        .and_is(just(delimiter.clone()).not())
        .repeated()
        .padded_by(just(delimiter))
}

fn dual_quote_escape_text<'a, I, E, D>(delimiter: D) -> impl Parser<'a, I, (), E>
where
    I: Input<'a, Token = char> + ValueInput<'a> + SliceInput<'a, Slice = &'a str>,
    E: ParserExtra<'a, I> + 'a,
    D: OrderedSeq<'a, char> + Clone,
{
    any()
        .and_is(just('\\').not())
        .and_is(just(delimiter.clone()).not())
        .ignored()
        .or(just('\\').then(any()).ignored())
        .or(just(delimiter.clone()).repeated().exactly(2))
        .repeated()
        .padded_by(just(delimiter))
}

fn backslash_escape_text<'a, I, E, D>(delimiter: D) -> impl Parser<'a, I, (), E>
where
    I: Input<'a, Token = char> + ValueInput<'a> + SliceInput<'a, Slice = &'a str>,
    E: ParserExtra<'a, I> + 'a,
    D: OrderedSeq<'a, char> + Clone,
{
    any()
        .and_is(just('\\').not())
        .and_is(just(delimiter.clone()).not())
        .ignored()
        .or(just('\\').then(any()).ignored())
        .repeated()
        .padded_by(just(delimiter))
}

fn raw_string<'a, I, E, D, S>(delimiter: D, style: S) -> impl Parser<'a, I, (Token<'a>, I::Span), E>
where
    I: Input<'a, Token = char> + ValueInput<'a> + SliceInput<'a, Slice = &'a str>,
    E: ParserExtra<'a, I> + 'a,
    D: OrderedSeq<'a, char> + Clone,
    S: Fn(Option<char>) -> StringStyle + 'static,
{
    // As in Spark, `r` or `R` makes a raw string only when it touches the opening quote:
    // `r '...'` is an identifier followed by a string.
    any()
        .filter(|c: &char| *c == 'r' || *c == 'R')
        .then_ignore(none_escape_text(delimiter))
        .map_with(move |prefix, e| {
            (
                Token::String {
                    raw: e.slice(),
                    style: style(Some(prefix)),
                },
                e.span(),
            )
        })
}

/// A string without a prefix. A word before a string, such as `X` in `X'ab'`, is its own
/// token, and the grammar decides what the pair means.
fn escape_string<'a, I, E, P>(
    text: P,
    style: StringStyle,
) -> impl Parser<'a, I, (Token<'a>, I::Span), E>
where
    I: Input<'a, Token = char> + ValueInput<'a> + SliceInput<'a, Slice = &'a str>,
    E: ParserExtra<'a, I> + 'a,
    P: Parser<'a, I, (), E>,
{
    text.map_with(move |(), e| {
        (
            Token::String {
                raw: e.slice(),
                style: style.clone(),
            },
            e.span(),
        )
    })
}

fn backtick_quoted_string<'a, I, E>() -> impl Parser<'a, I, (Token<'a>, I::Span), E>
where
    I: Input<'a, Token = char> + ValueInput<'a> + SliceInput<'a, Slice = &'a str>,
    E: ParserExtra<'a, I> + 'a,
{
    // The backtick character can be escaped by repeating it twice,
    // regardless of the parser options.
    none_of('`')
        .ignored()
        .or(just('`').repeated().exactly(2))
        .repeated()
        .padded_by(just('`'))
        .map_with(|(), e| {
            (
                Token::String {
                    raw: e.slice(),
                    style: StringStyle::BacktickQuoted,
                },
                e.span(),
            )
        })
}

fn unicode_escape_string<'a, I, E, D>(
    delimiter: D,
    style: StringStyle,
) -> impl Parser<'a, I, (Token<'a>, I::Span), E>
where
    I: Input<'a, Token = char> + ValueInput<'a> + SliceInput<'a, Slice = &'a str>,
    E: ParserExtra<'a, I> + 'a,
    D: OrderedSeq<'a, char> + Clone,
{
    just("U&")
        .ignore_then(none_escape_text(delimiter))
        .map_with(move |(), e| {
            (
                Token::String {
                    raw: e.slice(),
                    style: style.clone(),
                },
                e.span(),
            )
        })
}

fn dollar_quoted_string<'a, I, E>() -> impl Parser<'a, I, (Token<'a>, I::Span), E>
where
    I: Input<'a, Token = char> + ValueInput<'a> + SliceInput<'a, Slice = &'a str>,
    E: ParserExtra<'a, I> + 'a,
{
    let start = none_of('$').repeated().padded_by(just('$')).to_slice();
    let tag = just("").configure(|cfg, ctx| cfg.seq(*ctx));

    start
        .then_with_ctx(any().and_is(tag.not()).repeated().then_ignore(tag))
        .map_with(move |(tag, ()), e| {
            (
                Token::String {
                    raw: e.slice(),
                    style: StringStyle::DollarQuoted {
                        tag: tag.to_string(),
                    },
                },
                e.span(),
            )
        })
}

fn whitespace<'a, I, E, T>(c: char, token: T) -> impl Parser<'a, I, (Token<'a>, I::Span), E>
where
    I: Input<'a, Token = char> + ValueInput<'a> + SliceInput<'a, Slice = &'a str>,
    E: ParserExtra<'a, I> + 'a,
    T: Fn(usize) -> Token<'a> + 'static,
{
    just(c)
        .repeated()
        .at_least(1)
        .count()
        .map_with(move |count, e| (token(count), e.span()))
}

fn punctuation<'a, I, E>() -> impl Parser<'a, I, (Token<'a>, I::Span), E>
where
    I: Input<'a, Token = char> + ValueInput<'a> + SliceInput<'a, Slice = &'a str>,
    E: ParserExtra<'a, I> + 'a,
{
    any().try_map_with(|c: char, e| match Punctuation::from_char(c) {
        Some(p) => Ok((Token::Punctuation(p), e.span())),
        None => Err(chumsky::error::LabelError::expected_found(
            vec![],
            Some(c.into()),
            e.span(),
        )),
    })
}

fn string<'a, I, E>(
    options: &ParserOptions,
) -> impl Parser<'a, I, (Token<'a>, I::Span), E> + use<'a, I, E>
where
    I: Input<'a, Token = char> + ValueInput<'a> + SliceInput<'a, Slice = &'a str>,
    E: ParserExtra<'a, I> + 'a,
{
    let text = if options.allow_dual_quote_escape {
        |d: char| dual_quote_escape_text(d).boxed()
    } else {
        |d: char| backslash_escape_text(d).boxed()
    };

    let string = choice((
        raw_string('\'', |prefix| StringStyle::SingleQuoted { prefix }),
        raw_string('"', |prefix| StringStyle::DoubleQuoted { prefix }),
        escape_string(text('\''), StringStyle::SingleQuoted { prefix: None }),
        escape_string(text('"'), StringStyle::DoubleQuoted { prefix: None }),
        unicode_escape_string('\'', StringStyle::UnicodeSingleQuoted { escape: None }),
        unicode_escape_string('"', StringStyle::UnicodeDoubleQuoted { escape: None }),
        backtick_quoted_string(),
        dollar_quoted_string(),
    ));

    if options.allow_triple_quote_string {
        choice((
            // Multi-quote delimiter must come before one-quote delimiter.
            raw_string("'''", |prefix| StringStyle::TripleSingleQuoted { prefix }),
            raw_string("\"\"\"", |prefix| StringStyle::TripleDoubleQuoted {
                prefix,
            }),
            escape_string(
                backslash_escape_text("'''"),
                StringStyle::TripleSingleQuoted { prefix: None },
            ),
            escape_string(
                backslash_escape_text("\"\"\""),
                StringStyle::TripleDoubleQuoted { prefix: None },
            ),
            string,
        ))
        .boxed()
    } else {
        string.boxed()
    }
}

pub fn create_lexer<'a, I, E>(
    options: &ParserOptions,
) -> impl Parser<'a, I, Vec<(Token<'a>, I::Span)>, E> + use<'a, I, E>
where
    I: Input<'a, Token = char> + ValueInput<'a> + SliceInput<'a, Slice = &'a str>,
    E: ParserExtra<'a, I> + 'a,
{
    choice((
        // When the parsers can parse the same prefix, more specific parsers must come before
        // more general parsers to avoid ambiguity.
        single_line_comment(),
        // Hint delimiters are punctuation so SELECT can parse their contents.
        multi_line_comment().and_is(just("/*+").not()),
        string(options),
        word(),
        whitespace(' ', |count| Token::Space { count }),
        whitespace('\n', |count| Token::LineFeed { count }),
        whitespace('\r', |count| Token::CarriageReturn { count }),
        whitespace('\t', |count| Token::Tab { count }),
        punctuation(),
    ))
    .repeated()
    .collect()
    .then_ignore(end())
}

#[cfg(test)]
mod tests {
    use chumsky::Parser;

    use super::create_lexer;
    use crate::options::ParserOptions;
    use crate::string::StringValue;
    use crate::token::{StringStyle, Token};

    /// The tokens of `input` other than spaces, or `None` if it does not lex.
    fn tokens(input: &str) -> Option<Vec<Token<'_>>> {
        let options = ParserOptions::default();
        let tokens = create_lexer::<_, chumsky::extra::Default>(&options)
            .parse(input)
            .into_result()
            .ok()?;
        Some(
            tokens
                .into_iter()
                .map(|(token, _)| token)
                .filter(|token| !matches!(token, Token::Space { .. } | Token::Tab { .. }))
                .collect(),
        )
    }

    #[test]
    fn test_a_letter_before_a_string_is_a_word() {
        for (input, word, string) in [
            ("k 'v'", "k", "'v'"),
            ("k'v'", "k", "'v'"),
            ("k\t'v'", "k", "'v'"),
            ("X'ab'", "X", "'ab'"),
            ("x 'ab'", "x", "'ab'"),
            ("N'a'", "N", "'a'"),
            ("b\"a\"", "b", "\"a\""),
            ("r 'a'", "r", "'a'"),
            ("R \"a\"", "R", "\"a\""),
        ] {
            assert!(
                matches!(
                    tokens(input).as_deref(),
                    Some([
                        Token::Word { raw: w, .. },
                        Token::String {
                            raw: s,
                            style: StringStyle::SingleQuoted { prefix: None }
                                | StringStyle::DoubleQuoted { prefix: None },
                        },
                    ]) if *w == word && *s == string
                ),
                "{input}"
            );
        }
    }

    #[test]
    fn test_raw_string_prefix_touches_the_quote() {
        let options = ParserOptions::default();
        for (input, prefix, value) in [
            (r"r'a\nb'", 'r', r"a\nb"),
            (r"R'a\'", 'R', r"a\"),
            (r#"r"a\nb""#, 'r', r"a\nb"),
        ] {
            assert!(
                matches!(
                    tokens(input).as_deref(),
                    Some([Token::String { raw, style }])
                        if *raw == input
                            && style.prefix() == Some(prefix)
                            && matches!(
                                style.parse(raw, &options),
                                StringValue::Valid { value: v, .. } if v == value
                            )
                ),
                "{input}"
            );
        }
    }
}
