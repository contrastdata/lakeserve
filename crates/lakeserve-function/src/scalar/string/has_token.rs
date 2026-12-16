use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, BooleanArray};
use datafusion::arrow::datatypes::DataType;
use datafusion_common::cast::{as_large_string_array, as_string_array, as_string_view_array};
use datafusion_common::{Result, ScalarValue, exec_err};
use datafusion_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility};
use memchr::memmem::Finder;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum TokenMatch {
    Word,
    Prefix,
    Phrase,
}

pub fn words(value: &str) -> impl Iterator<Item = &str> {
    value
        .split(|c: char| !c.is_alphanumeric())
        .filter(|word| !word.is_empty())
}

/// Case-sensitive membership in the maximal Unicode alphanumeric runs of a string.
/// This must agree with the text index's SimpleTokenizer even on unindexed files.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct HasToken {
    signature: Signature,
    mode: TokenMatch,
}

impl Default for HasToken {
    fn default() -> Self {
        Self::new()
    }
}

impl HasToken {
    pub fn new() -> Self {
        Self {
            signature: Signature::string(2, Volatility::Immutable),
            mode: TokenMatch::Word,
        }
    }

    pub fn prefix() -> Self {
        Self {
            mode: TokenMatch::Prefix,
            ..Self::new()
        }
    }

    pub fn phrase() -> Self {
        Self {
            mode: TokenMatch::Phrase,
            ..Self::new()
        }
    }

    pub fn mode(&self) -> TokenMatch {
        self.mode
    }
}

impl ScalarUDFImpl for HasToken {
    fn name(&self) -> &str {
        match self.mode {
            TokenMatch::Word => "has_token",
            TokenMatch::Prefix => "has_token_prefix",
            TokenMatch::Phrase => "has_phrase",
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Boolean)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [text, token] = args.args.as_slice() else {
            return exec_err!("{} requires two string arguments", self.name());
        };
        has_token(text, token, self.mode)
    }
}

fn scalar(value: &ScalarValue) -> Result<Option<&str>> {
    match value.try_as_str() {
        Some(s) => Ok(s),
        None if value.is_null() => Ok(None),
        None => exec_err!("Token search requires strings, got {}", value.data_type()),
    }
}

fn strings(array: &ArrayRef) -> Result<Box<dyn Iterator<Item = Option<&str>> + '_>> {
    match array.data_type() {
        DataType::Utf8 => Ok(Box::new(as_string_array(array)?.iter())),
        DataType::LargeUtf8 => Ok(Box::new(as_large_string_array(array)?.iter())),
        DataType::Utf8View => Ok(Box::new(as_string_view_array(array)?.iter())),
        other => exec_err!("Token search requires strings, got {other}"),
    }
}

// Build the substring searcher once for a literal needle. Only decode the characters
// immediately next to each match. A nonempty UTF-8 needle matches at character boundaries.
// Overlapping matches can be skipped since they start inside an alphanumeric run.
fn matcher(token: &str, prefix: bool) -> impl Fn(&str) -> bool + '_ {
    let valid = !token.is_empty() && token.chars().all(char::is_alphanumeric);
    let finder = Finder::new(token);
    move |text| {
        valid
            && finder.find_iter(text.as_bytes()).any(|start| {
                let end = start + token.len();
                !text[..start].ends_with(char::is_alphanumeric)
                    && (prefix || !text[end..].starts_with(char::is_alphanumeric))
            })
    }
}

// A mismatch after repeated words may still leave the start of a phrase.
// Compute the Knuth-Morris-Pratt prefix lengths once per literal needle.
fn phrase(needle: &str) -> impl Fn(&str) -> bool + '_ {
    let terms: Vec<_> = words(needle).collect();
    let mut borders = vec![0; terms.len()];
    let advance = move |borders: &[usize], mut matched: usize, word: &str| {
        while matched > 0 && terms[matched] != word {
            matched = borders[matched - 1];
        }
        matched + usize::from(terms[matched] == word)
    };
    for (i, word) in words(needle).enumerate().skip(1) {
        borders[i] = advance(&borders, borders[i - 1], word);
    }
    move |text| {
        if borders.is_empty() {
            return false;
        }
        let mut matched = 0;
        words(text).any(|word| {
            matched = advance(&borders, matched, word);
            matched == borders.len()
        })
    }
}

fn search(needle: &str, mode: TokenMatch) -> impl Fn(&str) -> bool + '_ {
    let phrase = (mode == TokenMatch::Phrase).then(|| phrase(needle));
    let token = matcher(needle, mode == TokenMatch::Prefix);
    move |text| match &phrase {
        Some(check) => check(text),
        None => token(text),
    }
}

fn has_token(
    text: &ColumnarValue,
    token: &ColumnarValue,
    mode: TokenMatch,
) -> Result<ColumnarValue> {
    use ColumnarValue::{Array, Scalar};
    let result: BooleanArray = match token {
        Scalar(value) => {
            let needle = scalar(value)?.map(|s| search(s, mode));
            let matches = |s: Option<&str>| Some(needle.as_ref()?(s?));
            match text {
                Scalar(s) => return Ok(Scalar(ScalarValue::Boolean(matches(scalar(s)?)))),
                Array(values) => strings(values)?.map(matches).collect(),
            }
        }
        Array(tokens) => {
            let texts: Box<dyn Iterator<Item = Option<&str>> + '_> = match text {
                Scalar(s) => Box::new(std::iter::repeat(scalar(s)?)),
                Array(values) if values.len() == tokens.len() => strings(values)?,
                Array(_) => return exec_err!("Token search argument lengths differ"),
            };
            texts
                .zip(strings(tokens)?)
                .map(|(s, t)| Some(search(t?, mode)(s?)))
                .collect()
        }
    };
    Ok(Array(Arc::new(result)))
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{LargeStringArray, StringArray, StringViewArray};
    use datafusion_common::cast::as_boolean_array;

    use super::*;

    #[test]
    fn phrases_match_adjacent_complete_words_including_overlaps() {
        let text = "café_café/café 猫.猫咪 123";
        for needle in ["café café 猫", " 猫..猫咪", "123", "猫咪 123!"] {
            assert!(phrase(needle)(text), "{needle}");
        }
        for needle in [
            "",
            "!!!",
            "Café",
            "猫 123",
            "猫咪 猫",
            "猫 猫",
            "咪 123",
            "猫咪 12",
        ] {
            assert!(!phrase(needle)(text), "{needle}");
        }
    }

    #[test]
    fn matches_simple_tokenizer_rules() {
        for text in [
            "",
            "résumé_42",
            "error error2",
            "♥猫😺",
            "Αθήνα",
            "foo-bar",
            "ana",
            "anana",
            "abc\u{301}",
        ] {
            for token in [
                "",
                "résumé",
                "rés",
                "RÉSUMÉ",
                "42",
                "error",
                "error2",
                "猫",
                "Αθήνα",
                "Αθ",
                "-",
                "foo",
                "foo-bar",
                "ana",
                "abc",
            ] {
                let expected = !token.is_empty()
                    && text
                        .split(|c: char| !c.is_alphanumeric())
                        .any(|word| word == token);
                assert_eq!(
                    matcher(token, false)(text),
                    expected,
                    "text={text:?}, token={token:?}"
                );
                let starts_token = !token.is_empty()
                    && text
                        .split(|c: char| !c.is_alphanumeric())
                        .any(|word| word.starts_with(token));
                assert_eq!(
                    matcher(token, true)(text),
                    starts_token,
                    "text={text:?}, prefix={token:?}"
                );
            }
        }
    }

    #[test]
    fn propagates_nulls_and_broadcasts_either_argument() -> Result<()> {
        let text = ColumnarValue::Array(Arc::new(StringViewArray::from(vec![
            Some("paid-in-full"),
            Some("unpaid"),
            None,
            Some("paid"),
        ])));
        let token = ColumnarValue::Scalar(ScalarValue::Utf8(Some("paid".into())));
        let tokens = ColumnarValue::Array(Arc::new(LargeStringArray::from(vec![
            Some("paid"),
            Some("unpaid"),
            Some("paid"),
            None,
        ])));
        let array = |text: &ColumnarValue, term: &ColumnarValue| -> Result<Vec<Option<bool>>> {
            let ColumnarValue::Array(result) = has_token(text, term, TokenMatch::Word)? else {
                return exec_err!("expected an array");
            };
            Ok(as_boolean_array(&result)?.iter().collect())
        };
        assert_eq!(
            array(&text, &token)?,
            [Some(true), Some(false), None, Some(true)]
        );
        assert_eq!(array(&text, &tokens)?, [Some(true), Some(true), None, None]);
        assert_eq!(
            array(&token, &tokens)?,
            [Some(true), Some(false), Some(true), None]
        );
        let null = ColumnarValue::Scalar(ScalarValue::Utf8(None));
        assert_eq!(array(&text, &null)?, [None; 4]);
        assert!(matches!(
            has_token(&token, &null, TokenMatch::Prefix)?,
            ColumnarValue::Scalar(ScalarValue::Boolean(None))
        ));
        assert!(matches!(
            has_token(&token, &token, TokenMatch::Word)?,
            ColumnarValue::Scalar(ScalarValue::Boolean(Some(true)))
        ));
        let empty = ColumnarValue::Array(Arc::new(StringArray::from(Vec::<&str>::new())));
        assert!(array(&empty, &token)?.is_empty());
        Ok(())
    }
}
