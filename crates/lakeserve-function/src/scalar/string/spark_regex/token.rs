//! Conditions under which testing each maximal alphanumeric run is equivalent
//! to testing the whole value. This is deliberately narrower than RLIKE.

use fancy_regex::Regex;
use memchr::memmem::Finder;
use regex_syntax::hir::{Class, ClassUnicode, Hir, HirKind, Look};

use super::{SparkRegex, SparkRegexKind, java_regex};

/// A nonempty mandatory literal, with an optional exact test. A separator
/// in the literal could straddle tokens, so it must never enter this path.
pub struct TokenPattern {
    required: Finder<'static>,
    regex: Option<Regex>,
}

impl PartialEq for TokenPattern {
    fn eq(&self, other: &Self) -> bool {
        self.cache_key() == other.cache_key()
    }
}

impl TokenPattern {
    pub fn substring(needle: &str) -> Option<Self> {
        // Very short substrings tend to expand into many posting lists.
        if !(3..=1024).contains(&needle.len()) || !needle.chars().all(char::is_alphanumeric) {
            return None;
        }
        Some(Self {
            required: Finder::new(needle).into_owned(),
            regex: None,
        })
    }

    /// A regex and a substring may share a mandatory literal. Identify
    /// the matcher by its kind and complete expression, including guards.
    pub fn cache_key(&self) -> (bool, &[u8]) {
        match &self.regex {
            Some(re) => (true, re.as_str().as_bytes()),
            None => (false, self.required.needle()),
        }
    }

    /// A literal that every matching token contains.
    pub fn required(&self) -> &[u8] {
        self.required.needle()
    }

    pub fn matches(&self, term: &[u8]) -> Option<bool> {
        if self.required.find(term).is_none() {
            return Some(false);
        }
        match &self.regex {
            Some(re) => re.is_match(std::str::from_utf8(term).ok()?).ok(),
            None => Some(true),
        }
    }

    /// A literal prefilter is redundant only if every successful match
    /// contains that literal. Two independent words can occur in one row.
    pub fn implies(&self, other: &Self) -> bool {
        other.regex.is_none() && other.required.find(self.required.needle()).is_some()
    }
}

fn alphanumeric(class: &ClassUnicode) -> bool {
    class
        .iter()
        .all(|r| r.end().is_ascii() && (r.start()..=r.end()).all(|c| c.is_ascii_alphanumeric()))
}

// At the beginning of a token, either the input starts or the preceding
// character is a separator. A guard such as (^|[^a-z0-9]) accepts both.
// It may also accept characters *inside* a token, e.g. uppercase or é.
// Keeping the original expression on the entire token preserves those hits.
fn boundary(node: &Hir, edge: Look) -> bool {
    let node = match node.kind() {
        HirKind::Capture(c) => c.sub.as_ref(),
        _ => node,
    };
    let HirKind::Alternation(branches) = node.kind() else {
        return false;
    };
    let [a, b] = branches.as_slice() else {
        return false;
    };
    match (a.kind(), b.kind()) {
        (HirKind::Look(anchor), HirKind::Class(Class::Unicode(class)))
        | (HirKind::Class(Class::Unicode(class)), HirKind::Look(anchor))
            if *anchor == edge =>
        {
            let mut excluded = class.clone();
            excluded.negate();
            alphanumeric(&excluded)
        }
        _ => false,
    }
}

fn required_literal(pattern: &str) -> Option<TokenPattern> {
    // Stay in the common, linear syntax of the Java front end and
    // regex-syntax. Reject escapes, flag groups, assertions and repetition.
    if pattern.len() > 1024
        || pattern.contains("--")
        || !pattern
            .chars()
            .all(|c| c.is_alphanumeric() || "[]()^$|-".contains(c))
    {
        return None;
    }
    let parsed = regex_syntax::parse(pattern).ok()?;
    let mut parts = match parsed.kind() {
        HirKind::Concat(parts) => parts.as_slice(),
        _ => std::slice::from_ref(&parsed),
    };
    if boundary(parts.first()?, Look::Start) {
        parts = &parts[1..];
    }
    if boundary(parts.last()?, Look::End) {
        parts = &parts[..parts.len() - 1];
    }
    let mut longest = "";
    for part in parts {
        match part.kind() {
            HirKind::Literal(lit) => {
                let word = std::str::from_utf8(&lit.0).ok()?;
                if !word.chars().all(char::is_alphanumeric) {
                    return None;
                }
                if word.len() > longest.len() {
                    longest = word;
                }
            }
            HirKind::Class(Class::Unicode(class)) if alphanumeric(class) => {}
            _ => return None,
        }
    }
    TokenPattern::substring(longest)
}

impl SparkRegex {
    pub fn token_pattern(&self, pattern: &str) -> Option<TokenPattern> {
        if self.kind != SparkRegexKind::Like {
            return None;
        }
        let mut matcher = required_literal(pattern)?;
        matcher.regex = Some(java_regex::compile(pattern).ok()?);
        Some(matcher)
    }
}

#[cfg(test)]
#[expect(clippy::expect_used)]
mod tests {
    use super::*;
    use crate::scalar::string::has_token::words;

    #[test]
    fn token_tests_agree_with_whole_string_regex() {
        let like = SparkRegex::new(SparkRegexKind::Like);
        let corpus = [
            "",
            "cat",
            "écat",
            "Cat",
            "cat猫",
            "cat_cat",
            "7cat",
            "a12code",
            "abc",
            "大文字",
            "99",
            "💜",
            "a\u{301}",
        ];
        for pattern in [
            "cat",
            "cat([^a-z0-9]|$)",
            "(^|[^a-z])cat",
            "(^|[^A-Za-z0-9])cat($|[^A-Za-z0-9])",
            "([^a-z]|^)a[0-9][0-9]code",
            "大文字",
            "a[0-9]cat",
        ] {
            let matcher = like.token_pattern(pattern).expect("eligible token regex");
            let oracle = java_regex::compile(pattern).expect("valid test regex");
            for x in corpus {
                for y in corpus {
                    for s in ["", ".", "_", "Δ", "\n", "\r\n", "\u{2028}", "🚲", "9"] {
                        let value = format!("{x}{s}{y}");
                        let found =
                            words(&value).any(|t| matcher.matches(t.as_bytes()) == Some(true));
                        assert_eq!(
                            oracle.is_match(&value).ok(),
                            Some(found),
                            "{value:?} {pattern}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn decline_unsafe_or_nonselective_searches() {
        let like = SparkRegex::new(SparkRegexKind::Like);
        for pattern in [
            "",
            "a",
            ".*",
            "ab.efgh",
            "[^A-Z]abcd",
            "(^|[^a-z_])word",
            "abc([.]|$)",
            "^abc",
            "abc$",
            "abc-def",
            "(?i)hello",
            r"\bhello\b",
            "a[b-z]*abc",
            "abc[0-9A-z]",
            "abc[1",
            "abc|def",
            "abc([^a-z-]|$)",
            "abc[a-z--y]",
            "abc()$",
        ] {
            assert!(like.token_pattern(pattern).is_none(), "{pattern}");
        }
        assert!(
            SparkRegex::new(SparkRegexKind::Count)
                .token_pattern("needle")
                .is_none()
        );
        assert!(TokenPattern::substring("two words").is_none());
        assert!(TokenPattern::substring("a_b").is_none());
        let re = like.token_pattern("valu[eE]").expect("eligible");
        let literal = TokenPattern::substring("alu").expect("literal");
        let other = TokenPattern::substring("value").expect("literal");
        assert!(re.implies(&literal));
        assert!(!literal.implies(&re));
        assert!(!re.implies(&other));
    }
}
