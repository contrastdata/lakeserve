use std::cell::RefCell;
use std::fmt::Write;
use std::iter::Peekable;
use std::ops::Range;
use std::str::Chars;

use datafusion_common::{DataFusionError, Result, exec_datafusion_err, exec_err};
use fancy_regex::{Captures, Regex, RegexBuilder, RegexInput};

#[derive(Clone, Copy, Default)]
struct Flags {
    dot_all: bool,
    multiline: bool,
    unix_lines: bool,
    case_insensitive: bool,
    extended: bool,
}

/// Compiles a Java regular expression. An invalid pattern is Spark's
/// `INVALID_PARAMETER_VALUE.PATTERN` error.
pub fn compile(pattern: &str) -> Result<Regex> {
    if let Some(regex) = RECENT.with_borrow(|recent| {
        recent
            .iter()
            .find(|(recent, _)| recent == pattern)
            .map(|(_, regex)| regex.clone())
    }) {
        return Ok(regex);
    }
    let regex = compile_uncached(pattern)?;
    RECENT.with_borrow_mut(|recent| {
        if recent.len() == RECENT_PATTERNS {
            recent.remove(0);
        }
        recent.push((pattern.to_owned(), regex.clone()));
    });
    Ok(regex)
}

/// Whether searching a string for `pattern` cannot fail: it is valid, and needs none of the
/// features that fancy-regex backtracks for, which fail once they take too many steps.
pub fn never_backtracks(pattern: &str) -> bool {
    translate(pattern).is_ok_and(|translated| runs_on_plain_regex(&translated))
        && compile(pattern).is_ok()
}

/// Whether the plain `regex` engine finds the matches of `translated` that fancy-regex does: it
/// would take a possessive quantifier for a repeated one.
pub(super) fn runs_on_plain_regex(translated: &str) -> bool {
    !translated.contains(r"\G")
        && !["++", "*+", "?+", "}+"]
            .iter()
            .any(|possessive| translated.contains(possessive))
        && regex_syntax::parse(translated).is_ok()
}

/// The most patterns [`compile`] keeps compiled on each thread.
const RECENT_PATTERNS: usize = 8;

thread_local! {
    /// The patterns a thread compiled last. A function compiles its constant
    /// pattern for each batch it evaluates, which then happens once per thread.
    static RECENT: RefCell<Vec<(String, Regex)>> = const { RefCell::new(Vec::new()) };
}

fn compile_uncached(pattern: &str) -> Result<Regex> {
    let invalid = |error: &dyn std::fmt::Display| {
        exec_datafusion_err!(
            "[INVALID_PARAMETER_VALUE.PATTERN] The value of parameter(s) `regexp` is invalid: {error}"
        )
    };
    let translated = translate(pattern).map_err(|error| match error {
        DataFusionError::Execution(message) => invalid(&message),
        other => other,
    })?;
    RegexBuilder::new(&translated)
        .backtrack_limit(1_000_000)
        .allow_input_assertion_overrides(translated.contains(r"\G"))
        .build()
        .map_err(|error| invalid(&error))
}

/// The matches of a regular expression in a string, as Java's `Matcher.find` steps through them.
pub fn captures_iter<'a>(
    regex: &'a Regex,
    value: &'a str,
) -> impl Iterator<Item = Result<Captures<'a, str>>> + 'a {
    successive(
        value,
        |input| regex.captures_input(input),
        |captures| captures.get(0).map(|matched| matched.range()),
    )
}

/// Where the matches of [`captures_iter`] are, which takes less time to find than their groups.
pub fn find_iter<'a>(
    regex: &'a Regex,
    value: &'a str,
) -> impl Iterator<Item = Result<Range<usize>>> + 'a {
    successive(
        value,
        |input| Ok(regex.find_input(input)?.map(|matched| matched.range())),
        |range| Some(range.clone()),
    )
}

fn successive<'a, T: 'a>(
    value: &'a str,
    find: impl Fn(RegexInput<'a, str>) -> fancy_regex::Result<Option<T>> + 'a,
    range: impl Fn(&T) -> Option<Range<usize>> + 'a,
) -> impl Iterator<Item = Result<T>> + 'a {
    let mut position = Some(0);
    let mut continued = true;
    std::iter::from_fn(move || {
        let start = position.take()?;
        let input = RegexInput::new(value)
            .from_pos(start)
            .continue_from_previous_match_end(continued);
        match find(input) {
            Ok(Some(found)) => {
                let Some(matched) = range(&found) else {
                    return Some(exec_err!(
                        "Regular expression did not return its full match"
                    ));
                };
                continued = !matched.is_empty();
                position = if continued {
                    Some(matched.end)
                } else {
                    value[matched.end..]
                        .chars()
                        .next()
                        .map(|ch| matched.end + ch.len_utf8())
                };
                Some(Ok(found))
            }
            Ok(None) => None,
            Err(error) => Some(exec_err!("Regular expression matching failed: {error}")),
        }
    })
}

pub fn translate(pattern: &str) -> Result<String> {
    let mut output = String::with_capacity(pattern.len());
    let mut chars = pattern.chars().peekable();
    let mut flags = Flags::default();
    let mut groups = Vec::new();
    let mut classes = Vec::new();

    while let Some(ch) = next_token(&mut chars, flags) {
        if ch == '\\' {
            let Some(escaped) = chars.next() else {
                return exec_err!("Invalid regular expression: trailing backslash");
            };
            if escaped == 'Q' {
                while let Some(literal) = chars.next() {
                    if literal == '\\' && chars.peek() == Some(&'E') {
                        chars.next();
                        break;
                    }
                    write!(output, "\\x{{{:x}}}", u32::from(literal)).map_err(|error| {
                        exec_datafusion_err!("Invalid regular expression: {error}")
                    })?;
                    if let Some(state) = classes.last_mut() {
                        *state = 2;
                    }
                }
            } else if escaped == 'Z' && classes.is_empty() {
                output.push_str(end_anchor(flags.unix_lines, false));
            } else {
                output.push('\\');
                output.push(escaped);
                if let Some(state) = classes.last_mut() {
                    *state = 2;
                }
            }
            continue;
        }

        if ch == '[' {
            if let Some(state) = classes.last_mut() {
                *state = 2;
            }
            classes.push(0);
            output.push(ch);
            continue;
        }
        if let Some(state) = classes.last_mut() {
            if ch == ']' && *state == 2 {
                classes.pop();
            } else if ch == '^' && *state == 0 {
                *state = 1;
            } else {
                *state = 2;
            }
            output.push(ch);
            continue;
        }

        match ch {
            '(' => {
                let mut lookahead = chars.clone();
                if next_token(&mut lookahead, flags) == Some('?')
                    && next_token(&mut lookahead, flags)
                        .is_some_and(|ch| ch.is_ascii_alphabetic() || ch == '-')
                {
                    next_token(&mut chars, flags);
                    let previous = flags;
                    let mut enabled = true;
                    loop {
                        match next_token(&mut chars, flags) {
                            Some('s') => flags.dot_all = enabled,
                            Some('m') => flags.multiline = enabled,
                            Some('d') => flags.unix_lines = enabled,
                            Some('i') => flags.case_insensitive = enabled,
                            Some('x') => flags.extended = enabled,
                            Some('-') if enabled => enabled = false,
                            Some(':') => {
                                groups.push(previous);
                                output.push_str(if flags.case_insensitive {
                                    "(?i:"
                                } else {
                                    "(?-i:"
                                });
                                break;
                            }
                            Some(')') => {
                                output.push_str(if flags.case_insensitive {
                                    "(?i)"
                                } else {
                                    "(?-i)"
                                });
                                break;
                            }
                            Some(flag) => {
                                return exec_err!(
                                    "Invalid or unsupported regular expression flag: {flag}"
                                );
                            }
                            None => return exec_err!("Invalid regular expression: unclosed flags"),
                        }
                    }
                } else {
                    groups.push(flags);
                    output.push(ch);
                }
            }
            ')' => {
                flags = groups.pop().ok_or_else(|| {
                    exec_datafusion_err!(
                        "Invalid regular expression: unmatched closing parenthesis"
                    )
                })?;
                output.push(ch);
            }
            '.' => output.push_str(if flags.dot_all {
                "(?s:.)"
            } else if flags.unix_lines {
                r"[^\n]"
            } else {
                r"[^\n\r\x{85}\x{2028}\x{2029}]"
            }),
            '^' => output.push_str(if !flags.multiline {
                r"\A"
            } else if flags.unix_lines {
                r"(?:(?:\A|(?<=\n))(?!\z))"
            } else {
                r"(?:(?:\A|(?<=[\n\x{85}\x{2028}\x{2029}])|(?<=\r)(?!\n))(?!\z))"
            }),
            '$' => output.push_str(end_anchor(flags.unix_lines, flags.multiline)),
            _ => output.push(ch),
        }
    }

    if !classes.is_empty() || !groups.is_empty() {
        return exec_err!("Invalid regular expression: unclosed group or character class");
    }
    if output.is_empty() && !pattern.is_empty() {
        output.push_str("(?:)");
    }
    Ok(output)
}

fn next_token(chars: &mut Peekable<Chars<'_>>, flags: Flags) -> Option<char> {
    loop {
        let ch = chars.next()?;
        if !flags.extended {
            return Some(ch);
        }
        if ch.is_ascii_whitespace() || ch == '\u{b}' {
            continue;
        }
        if ch != '#' {
            return Some(ch);
        }
        while chars.peek().is_some_and(|ch| {
            *ch != '\n'
                && (flags.unix_lines || !matches!(ch, '\r' | '\u{85}' | '\u{2028}' | '\u{2029}'))
        }) {
            chars.next();
        }
    }
}

fn end_anchor(unix_lines: bool, multiline: bool) -> &'static str {
    match (unix_lines, multiline) {
        (true, true) => r"(?=\n|\z)",
        (true, false) => r"(?=\n?\z)",
        (false, true) => r"(?:\z|(?=\r|[\x{85}\x{2028}\x{2029}])|(?<!\r)(?=\n))",
        (false, false) => r"(?:\z|(?=\r\n?\z)|(?<!\r)(?=\n\z)|(?=[\x{85}\x{2028}\x{2029}]\z))",
    }
}

#[cfg(test)]
#[expect(clippy::expect_used)]
mod tests {
    use super::*;

    fn spans(pattern: &str, value: &str) -> Result<Vec<(usize, usize)>> {
        let regex = compile(pattern)?;
        let spans = captures_iter(&regex, value)
            .map(|captures| {
                let captures = captures?;
                let matched = captures.get(0).expect("full match");
                Ok((matched.start(), matched.end()))
            })
            .collect::<Result<Vec<_>>>()?;
        let found = find_iter(&regex, value)
            .map(|matched| matched.map(|matched| (matched.start, matched.end)))
            .collect::<Result<Vec<_>>>()?;
        assert_eq!(found, spans, "{pattern}");
        Ok(spans)
    }

    #[test]
    fn test_invalid_pattern_error_class() {
        for pattern in [r"%SystemDrive%\Users.*", "a(", r"a\"] {
            let error = compile(pattern).err().map(|e| e.to_string());
            assert!(
                error
                    .as_deref()
                    .is_some_and(|e| e.contains("[INVALID_PARAMETER_VALUE.PATTERN]")),
                "{pattern}: {error:?}"
            );
        }
    }

    #[test]
    fn java_line_terminators() -> Result<()> {
        for terminator in ["\n", "\r", "\r\n", "\u{85}", "\u{2028}", "\u{2029}"] {
            let text = format!("a{terminator}b");
            let last = text.len() - 1;
            assert_eq!(spans(".", &text)?, vec![(0, 1), (last, text.len())]);
            assert_eq!(spans("(?m)^.$", &text)?, vec![(0, 1), (last, text.len())]);
            assert_eq!(spans("(?s).", &text)?.len(), text.chars().count());
            assert_eq!(
                spans("(?d).", &text)?.len(),
                text.chars().filter(|ch| *ch != '\n').count()
            );
            let final_line = format!("a{terminator}");
            for pattern in ["$", r"\Z"] {
                assert_eq!(
                    spans(pattern, &final_line)?,
                    vec![(1, 1), (final_line.len(), final_line.len())]
                );
            }
            assert_eq!(spans("(?m)^", &final_line)?, vec![(0, 0)]);
        }
        Ok(())
    }

    #[test]
    fn empty_input_and_crlf_boundaries() -> Result<()> {
        assert_eq!(spans("^", "")?, vec![(0, 0)]);
        assert_eq!(spans("$", "")?, vec![(0, 0)]);
        assert_eq!(spans(r"\Z", "")?, vec![(0, 0)]);
        assert!(spans("(?m)^", "")?.is_empty());
        assert!(spans("(?dm)^", "")?.is_empty());
        assert_eq!(spans("(?m)$", "")?, vec![(0, 0)]);
        assert_eq!(spans("(?m)^", "a\r\nb\r\n")?, vec![(0, 0), (3, 3)]);
        assert_eq!(spans("(?m)$", "a\r\nb\r\n")?, vec![(1, 1), (4, 4), (6, 6)]);
        assert_eq!(spans("(?dm)$", "a\r\n")?, vec![(2, 2), (3, 3)]);
        assert_eq!(spans(r"(?d)\Z", "a\r\n")?, vec![(2, 2), (3, 3)]);
        assert_eq!(spans(r"\Z", "a\n\n")?, vec![(2, 2), (3, 3)]);
        Ok(())
    }

    #[test]
    fn scoped_flags_preserve_captures() -> Result<()> {
        let regex = compile(r"((?s).)(.)(?d:(.))(?-s:(.))")?;
        let captures = regex
            .captures("\na\rb")
            .expect("matching succeeds")
            .expect("matching captures");
        assert_eq!(captures.len(), 5);
        for (group, expected) in ["\na\rb", "\n", "a", "\r", "b"].into_iter().enumerate() {
            assert_eq!(captures.get(group).expect("capture").as_str(), expected);
        }
        assert!(spans("(?s:.).", "\n\n")?.is_empty());
        assert!(spans("(?d:.).", "\r\r")?.is_empty());
        assert_eq!(spans("(?s:(?-s:.).)", "a\n")?, vec![(0, 2)]);
        assert_eq!(spans("(?m:^a$)|^b$", "b\na")?, vec![(2, 3)]);
        Ok(())
    }

    #[test]
    fn escapes_classes_quotes_and_comments() -> Result<()> {
        for pattern in [r"\.\^\$", r"[.][\^][$]", r"\Q.^$\E", r"\Q.^$"] {
            assert_eq!(spans(pattern, ".^$")?, vec![(0, 3)]);
        }
        assert_eq!(spans(r"[\Q.^$[]-\E]+", ".^$[]-")?, vec![(0, 6)]);
        assert_eq!(spans(r"[a-z&&[^b]]+", "abc")?, vec![(0, 1), (2, 3)]);
        assert_eq!(spans("(?x). # (?s) . $ [\n .", "ab")?, vec![(0, 2)]);
        assert_eq!(spans("(?x)[ . # $ ]\n ^ ]+", ".^")?, vec![(0, 2)]);
        assert_eq!(spans(r"(?x)\Q #.$ \E", " #.$ ")?, vec![(0, 5)]);
        assert_eq!(spans("(?x).\u{b}.", "ab")?, vec![(0, 2)]);
        assert_eq!(spans("(?x).#comment\u{85}.", "a\u{85}b")?, vec![(0, 4)]);
        assert_eq!(spans("(?dx).#comment\u{85}.", "ab")?, vec![(0, 1), (1, 2)]);
        assert_eq!(spans("(?x:.)(?-x: ) .", "a  b")?, vec![(0, 4)]);
        assert!(!compile(r"\Q\E")?.as_str().is_empty());
        Ok(())
    }

    #[test]
    fn iteration_keeps_empty_matches_and_utf8_boundaries() -> Result<()> {
        assert_eq!(spans("a*", "a")?, vec![(0, 1), (1, 1)]);
        assert_eq!(spans("", "é中😀")?, vec![(0, 0), (2, 2), (5, 5), (9, 9)]);
        assert_eq!(spans(r"\G", "aa")?, vec![(0, 0)]);
        assert_eq!(spans(r"\G.*", "a\nb")?, vec![(0, 1), (1, 1)]);
        Ok(())
    }

    #[test]
    fn invalid_patterns_and_matching_errors() -> Result<()> {
        for pattern in [
            "[", "(", ")", "\\", "(?s", "(?d--m)", "(?q)", "(?U).", "(?u).", r"\E", r"[\Z]",
            r"\Q\E*",
        ] {
            assert!(compile(pattern).is_err(), "{pattern}");
        }
        let regex = RegexBuilder::new("(x+x+)+(?>y)")
            .backtrack_limit(1)
            .build()
            .expect("valid pattern");
        let mut matches = captures_iter(&regex, "xxxxxxxxxxy");
        assert!(matches.next().expect("matching error").is_err());
        assert!(matches.next().is_none());
        Ok(())
    }
}
