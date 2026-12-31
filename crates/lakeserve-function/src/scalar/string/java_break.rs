//! The sentences and words of a text, as the `BreakIterator` of Java 17 finds them.
//!
//! The rules are those that its answers for generated texts show. They leave out what it does with a
//! period near the end of a text without a letter after it, where it can find more or fewer sentences
//! without words.

use std::ops::Range;

/// The sentences of `text`, which cover it.
pub(super) fn sentences(text: &str) -> Vec<&str> {
    let characters = text.char_indices().collect::<Vec<_>>();
    let kinds = characters
        .iter()
        .map(|(_, c)| SentencePart::of(*c))
        .collect::<Vec<_>>();
    let mut sentences = vec![];
    let mut start = 0;
    let mut at = 0;
    while at < kinds.len() {
        let end = match kinds[at] {
            SentencePart::Paragraph => at + 1,
            SentencePart::Terminator => after_terminator(&kinds, at),
            SentencePart::Period => {
                let closed = skip(&kinds, at + 1, |kind| {
                    kind == SentencePart::Period || kind.closes()
                });
                match after_period(&kinds, closed) {
                    AfterPeriod::Ends(end) => end,
                    AfterPeriod::GoesOn => {
                        at = closed;
                        continue;
                    }
                    AfterPeriod::IsAlone if at > start => at,
                    AfterPeriod::IsAlone => at + 1,
                }
            }
            _ => {
                at += 1;
                continue;
            }
        };
        let offset = characters
            .get(end)
            .map_or(text.len(), |(offset, _)| *offset);
        sentences.push(&text[start..offset]);
        (start, at) = (offset, end);
    }
    if start < text.len() {
        sentences.push(&text[start..]);
    }
    sentences
}

/// What a character is to the end of a sentence.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SentencePart {
    /// Ends a sentence whatever follows.
    Terminator,
    /// Ends a sentence unless it goes on after it.
    Period,
    Paragraph,
    Space,
    /// Ends a quotation or parenthesis.
    Closer,
    /// Can both end and begin a quotation.
    Quote,
    /// Belongs to the character before it.
    Mark,
    Lowercase,
    /// A letter that is not lowercase, which can begin a sentence.
    Letter,
    /// What can follow a period in a sentence.
    Digit,
    /// Other symbols, which can stand before the first word of a sentence.
    Symbol,
}

impl SentencePart {
    fn of(c: char) -> Self {
        match c {
            '!' | '?' | '\u{3002}' | '\u{ff01}' | '\u{ff1f}' | '\u{964}' => Self::Terminator,
            '.' | '\u{ff0e}' => Self::Period,
            '\u{2029}' => Self::Paragraph,
            '\'' | '"' => Self::Quote,
            ')' | ']' | '}' | '\u{bb}' | '\u{2019}' | '\u{201d}' | '\u{203a}' | '\u{3009}'
            | '\u{300b}' | '\u{300d}' | '\u{300f}' | '\u{3011}' | '\u{ff09}' | '\u{ff3d}'
            | '\u{ff5d}' => Self::Closer,
            ',' => Self::Digit,
            '\u{b}' | '\u{85}' => Self::Symbol,
            _ if c.is_whitespace() => Self::Space,
            _ if is_mark(c) => Self::Mark,
            _ if c.is_numeric() => Self::Digit,
            _ if c.is_lowercase() => Self::Lowercase,
            _ if c.is_alphabetic() => Self::Letter,
            _ => Self::Symbol,
        }
    }

    fn closes(self) -> bool {
        matches!(self, Self::Closer | Self::Quote | Self::Mark)
    }
}

fn skip(kinds: &[SentencePart], from: usize, is: impl Fn(SentencePart) -> bool) -> usize {
    let rest = kinds.get(from..).unwrap_or_default();
    from + rest.iter().take_while(|kind| is(**kind)).count()
}

/// The end of the sentence that the terminator at `at` ends.
fn after_terminator(kinds: &[SentencePart], at: usize) -> usize {
    use SentencePart::*;
    let closed = skip(kinds, at, |kind| {
        matches!(kind, Terminator | Period) || kind.closes()
    });
    let spaced = skip(kinds, closed, |kind| matches!(kind, Space | Mark));
    skip(kinds, spaced, |kind| kind == Paragraph).min(spaced + 1)
}

/// What a sentence does after a period.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum AfterPeriod {
    /// It ends there.
    Ends(usize),
    GoesOn,
    /// It ends before the period, which is a sentence of its own.
    IsAlone,
}

/// Whether a sentence goes on after a period that, with what closes after it, is before `closed`.
fn after_period(kinds: &[SentencePart], closed: usize) -> AfterPeriod {
    use AfterPeriod::*;
    use SentencePart::*;
    let kind = |at: usize| kinds.get(at).copied();
    let next = skip(kinds, closed, |kind| matches!(kind, Space | Mark));
    let spaces = kinds[closed..next].iter().filter(|kind| **kind == Space);
    let spaces = spaces.count();
    let is_quoted = kind(closed - 1) == Some(Quote);
    // Another sentence can begin with symbols, but only before a letter.
    let word = skip(kinds, next, |kind| matches!(kind, Quote | Symbol));
    match kind(next) {
        Some(Paragraph) => Ends(next + 1),
        Some(Terminator) if spaces == 0 => Ends(after_terminator(kinds, next)),
        Some(Letter) if spaces > 0 || is_quoted => Ends(next),
        Some(Lowercase) if spaces > 1 || is_quoted && spaces == 0 => Ends(next),
        Some(Quote | Symbol) => match kind(word) {
            Some(Letter | Lowercase) => Ends(next),
            Some(_) if spaces == 1 || spaces == 0 && !is_quoted => GoesOn,
            _ => IsAlone,
        },
        _ => GoesOn,
    }
}

/// The words of `sentence`: what begins with a letter or a digit, among its parts.
pub(super) fn words(sentence: &str) -> Vec<&str> {
    let characters = sentence.char_indices().collect::<Vec<_>>();
    let kinds = characters
        .iter()
        .map(|(_, c)| WordPart::of(*c))
        .collect::<Vec<_>>();
    let scan = Words(&kinds);
    let mut words = vec![];
    let mut at = 0;
    while at < kinds.len() {
        let part = scan.part(at);
        if scan.is_word(part.start) && !characters[part.start].1.is_other_number() {
            let offset = |at: usize| characters.get(at).map_or(sentence.len(), |(at, _)| *at);
            words.push(&sentence[offset(part.start)..offset(part.end)]);
        }
        at = part.end;
    }
    words
}

trait OtherNumber {
    fn is_other_number(self) -> bool;
}

impl OtherNumber for char {
    /// Whether this is a number but not a decimal digit, such as `²` or `Ⅷ`, which is part of a word
    /// but does not begin one.
    fn is_other_number(self) -> bool {
        self.is_numeric()
            && !self.is_ascii_digit()
            && (matches!(self, '\u{b2}' | '\u{b3}' | '\u{b9}' | '\u{bc}'..='\u{be}')
                || matches!(self, '\u{2070}'..='\u{218b}' | '\u{2460}'..='\u{2793}')
                || matches!(self, '\u{3007}'..='\u{33ff}'))
    }
}

/// What a character is to a word.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WordPart {
    Letter,
    Digit,
    Kanji,
    Hiragana,
    Katakana,
    /// The mark that makes a vowel long, in Hiragana and Katakana.
    LongVowel,
    /// Belongs to the character before it.
    Mark,
    /// `.`, which joins letters, joins digits, and can begin a number.
    Period,
    /// Joins letters, and digits.
    Quote,
    /// Joins digits.
    Comma,
    /// Joins letters.
    Dash,
    /// Can begin a number.
    Currency,
    /// Can end a number.
    Percent,
    Other,
}

impl WordPart {
    fn of(c: char) -> Self {
        match c {
            '.' => Self::Period,
            '\'' | '"' => Self::Quote,
            ',' => Self::Comma,
            '-' | '_' | '\u{ad}' | '\u{2010}'..='\u{2015}' | '\u{203f}' | '\u{2040}' => Self::Dash,
            '#' | '$' | '\u{a3}'..='\u{a5}' | '\u{20a0}'..='\u{20cf}' => Self::Currency,
            '%' | '&' | '\u{a2}' | '\u{2030}' | '\u{2031}' => Self::Percent,
            '\u{30fc}' => Self::LongVowel,
            _ if is_mark(c) => Self::Mark,
            '\u{3041}'..='\u{309f}' => Self::Hiragana,
            '\u{30a1}'..='\u{30fa}' => Self::Katakana,
            '\u{3400}'..='\u{4dbf}' | '\u{4e00}'..='\u{9fff}' => Self::Kanji,
            _ if c.is_numeric() => Self::Digit,
            _ if c.is_alphabetic() => Self::Letter,
            _ => Self::Other,
        }
    }
}

struct Words<'a>(&'a [WordPart]);

impl Words<'_> {
    fn at(&self, at: usize) -> Option<WordPart> {
        self.0.get(at).copied()
    }

    fn is_word(&self, at: usize) -> bool {
        use WordPart::*;
        matches!(
            self.at(at),
            Some(Letter | Digit | Kanji | Hiragana | Katakana | LongVowel)
        )
    }

    fn skip(&self, from: usize, is: impl Fn(WordPart) -> bool) -> usize {
        let rest = self.0.get(from..).unwrap_or_default();
        from + rest.iter().take_while(|part| is(**part)).count()
    }

    /// The part that begins at `start`.
    fn part(&self, start: usize) -> Range<usize> {
        use WordPart::*;
        let run = |is: fn(WordPart) -> bool| {
            let end = self.skip(start, is);
            self.skip(end, |part| part == Mark)
        };
        let end = match self.0[start] {
            Letter | Digit => self.letters_and_numbers(start),
            Period | Currency => {
                let number = self.skip(start + 1, |part| part == Mark);
                match self.at(number) {
                    Some(Digit) => self.letters_and_numbers(number),
                    _ => number,
                }
            }
            Kanji => run(|part| part == Kanji),
            Hiragana => run(|part| matches!(part, Hiragana | LongVowel)),
            Katakana => run(|part| matches!(part, Katakana | LongVowel)),
            LongVowel => run(|part| matches!(part, Hiragana | LongVowel))
                .max(run(|part| matches!(part, Katakana | LongVowel))),
            _ => self.skip(start + 1, |part| part == Mark),
        };
        start..end
    }

    /// The end of the letters from `at`, and of what `joins` them.
    fn joined(&self, mut at: usize, of: WordPart, joins: fn(WordPart) -> bool) -> usize {
        loop {
            at = self.skip(at, |part| part == of || part == WordPart::Mark);
            if !self.at(at).is_some_and(joins) || self.at(at + 1) != Some(of) {
                return at;
            }
            at += 1;
        }
    }

    /// The end of the words and numbers from `at` that follow each other. A number may end with a
    /// percent sign, which ends all of them.
    fn letters_and_numbers(&self, mut at: usize) -> usize {
        use WordPart::*;
        loop {
            at = match self.at(at) {
                Some(Letter) => {
                    self.joined(at, Letter, |part| matches!(part, Period | Quote | Dash))
                }
                Some(Digit) => {
                    let end = self.joined(at, Digit, |part| matches!(part, Period | Quote | Comma));
                    if self.at(end) == Some(Percent) {
                        return self.skip(end + 1, |part| part == Mark);
                    }
                    end
                }
                _ => return at,
            };
        }
    }
}

/// Whether `c` belongs to the character before it: a combining mark, or a character without a form.
fn is_mark(c: char) -> bool {
    matches!(
        c,
        '\u{300}'..='\u{36f}'
            | '\u{483}'..='\u{489}'
            | '\u{591}'..='\u{5bd}'
            | '\u{610}'..='\u{61a}'
            | '\u{64b}'..='\u{65f}'
            | '\u{93c}'
            | '\u{93e}'..='\u{94d}'
            | '\u{1ab0}'..='\u{1aff}'
            | '\u{1dc0}'..='\u{1dff}'
            | '\u{200b}'..='\u{200f}'
            | '\u{2060}'..='\u{2064}'
            | '\u{20d0}'..='\u{20f0}'
            | '\u{3099}'
            | '\u{309a}'
            | '\u{fe00}'..='\u{fe0f}'
            | '\u{fe20}'..='\u{fe2f}'
            | '\u{feff}'
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The expected parts are those of Java 17.
    #[test]
    fn a_text_breaks_as_in_java() {
        for (text, expected) in [
            (
                "Pi is 3.14, e is 2.7. Next one!",
                vec!["Pi|is|3.14|e|is|2.7", "Next|one"],
            ),
            ("He said \"no.\" Then left", vec!["He|said|no", "Then|left"]),
            (
                "Mr. Smith went. He left?",
                vec!["Mr", "Smith|went", "He|left"],
            ),
            (
                "a-b c_d e'f g.h 1,000 x@y.com",
                vec!["a-b|c_d|e'f|g.h|1,000|x|y.com"],
            ),
            ("10% of $5 #tag, 50¢ a$1", vec!["10%|of|tag|50¢|a"]),
            ("A.B.C. is U.S.A. now", vec!["A.B.C|is|U.S.A|now"]),
            ("wait... what?! ok", vec!["wait|what", "ok"]),
            (
                "etc. and so on.  and more",
                vec!["etc|and|so|on", "and|more"],
            ),
            (
                "She left. (He stayed.) \"Why?\" ok",
                vec!["She|left", "He|stayed", "Why", "ok"],
            ),
            ("one\ntwo. three\r\nFour", vec!["one|two|three|Four"]),
            (
                "a.b.C 1.2.3 .5 1.a a.1 x1y2z3%w",
                vec!["a.b.C|1.2.3|1|a|a|x1y2z3%|w"],
            ),
            (
                "日本語です。テスト ラーメン",
                vec!["日本語|です", "テスト|ラーメン"],
            ),
            ("é\u{301}a ß² ²x Ⅷ", vec!["é\u{301}a|ß²"]),
            ("par\u{2029}next", vec!["par", "next"]),
            ("", vec![]),
            ("   ", vec![""]),
            ("Five.  $5. \"", vec!["Five", "", "", "", ""]),
            (
                "v1.2-rc3 e-mail_2 o\"clock",
                vec!["v1.2|rc3|e-mail|2|o\"clock"],
            ),
        ] {
            let found = sentences(text)
                .into_iter()
                .map(|sentence| words(sentence).join("|"))
                .collect::<Vec<_>>();
            assert_eq!(found, expected, "{text:?}");
        }
    }
}
