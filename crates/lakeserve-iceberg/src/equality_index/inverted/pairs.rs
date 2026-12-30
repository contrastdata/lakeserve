//! Which pairs of neighbouring letters occur in each group of 256 words of a dictionary.
//!
//! A word can only contain a substring if its group holds all pairs of the substring, so a
//! search reads the groups that do. Most distinct words of logs and traces are hexadecimal
//! identifiers: they hold no pair of nearly any substring of a word. Readers that do not know
//! this file of the directory skip it, and an index without it has its whole dictionary read.

use tantivy::InvertedIndexReader;

use super::MAX_READ;
use super::pattern::MAX_KEYS;

pub(super) const EXTENSION: &str = "pairs-v1";
const WORDS: usize = 256;
/// The digits, the letters without case, and one class for every other byte. Both the words and
/// the substring map to classes, so sharing one can only keep a group, never drop it.
const CLASSES: usize = 37;
const PAIRS: usize = CLASSES * CLASSES;
/// Groups are read together if at most this many others lie between them, about 32 KiB.
const JOIN: usize = 8;
const MAX_SPANS: usize = 16;

fn class(byte: u8) -> usize {
    match byte {
        b'0'..=b'9' => usize::from(byte - b'0'),
        b'a'..=b'z' => usize::from(byte - b'a') + 10,
        b'A'..=b'Z' => usize::from(byte - b'A') + 10,
        _ => 36,
    }
}

fn pairs(word: &[u8]) -> impl Iterator<Item = usize> {
    word.array_windows()
        .map(|&[left, right]| class(left) * CLASSES + class(right))
}

/// The number of groups, a length and the first bytes of each group but the first that sort it
/// after the group before, and one bitmap of the groups for each pair.
pub(super) fn encode(reader: &InvertedIndexReader) -> Option<Vec<u8>> {
    let words = reader.terms().num_terms();
    if words > MAX_KEYS {
        return None;
    }
    let groups = words.div_ceil(WORDS);
    let width = groups.div_ceil(8);
    let mut bytes = u32::try_from(groups).ok()?.to_le_bytes().to_vec();
    let mut bitmaps = vec![0_u8; PAIRS * width];
    let mut previous = Vec::new();
    let mut stream = reader.terms().stream().ok()?;
    for i in 0..words {
        let (word, _) = stream.next()?;
        let group = i / WORDS;
        if i > 0 && i % WORDS == 0 {
            let shared = previous.iter().zip(word).take_while(|(a, b)| a == b);
            let start = word.get(..=shared.count())?;
            bytes.push(u8::try_from(start.len()).ok()?);
            bytes.extend_from_slice(start);
        }
        if i % WORDS == WORDS - 1 {
            previous.clear();
            previous.extend_from_slice(word);
        }
        for pair in pairs(word) {
            bitmaps[pair * width + group / 8] |= 1 << (group % 8);
        }
    }
    bytes.extend_from_slice(&bitmaps);
    (stream.next().is_none() && bytes.len() <= MAX_READ).then_some(bytes)
}

/// Consecutive words of a dictionary from `start` until before `end`.
#[derive(Debug, PartialEq)]
pub(super) struct Span<'a> {
    pub(super) start: Option<&'a [u8]>,
    pub(super) end: Option<&'a [u8]>,
    pub(super) words: usize,
}

/// The parts of a dictionary of `words` that can hold `literal`, in order. None if the file does
/// not fit the dictionary, or if reading all of it is about as cheap.
pub(super) fn spans<'a>(bytes: &'a [u8], words: usize, literal: &[u8]) -> Option<Vec<Span<'a>>> {
    let (groups, mut rest) = bytes.split_first_chunk::<4>()?;
    let groups = u32::from_le_bytes(*groups) as usize;
    if groups == 0 || groups != words.div_ceil(WORDS) {
        return None;
    }
    let mut starts = vec![None];
    for _ in 1..groups {
        let (len, tail) = rest.split_first()?;
        let (start, tail) = tail.split_at_checked(usize::from(*len))?;
        starts.push(Some(start));
        rest = tail;
    }
    let width = groups.div_ceil(8);
    if rest.len() != PAIRS * width {
        return None;
    }
    let mut keep = vec![u8::MAX; width];
    for pair in pairs(literal) {
        for (kept, group) in keep.iter_mut().zip(&rest[pair * width..]) {
            *kept &= group;
        }
    }
    let mut ranges: Vec<std::ops::Range<usize>> = vec![];
    for group in (0..groups).filter(|group| keep[group / 8] & (1 << (group % 8)) != 0) {
        match ranges.last_mut() {
            Some(last) if group - last.end <= JOIN => last.end = group + 1,
            _ => ranges.push(group..group + 1),
        }
    }
    let kept = ranges.iter().map(ExactSizeIterator::len).sum::<usize>();
    if ranges.len() > MAX_SPANS || kept > groups / 2 {
        return None;
    }
    let spans = ranges.into_iter().map(|range| Span {
        start: starts[range.start],
        end: starts.get(range.end).copied().flatten(),
        words: (range.end * WORDS).min(words) - range.start * WORDS,
    });
    Some(spans.collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record(kept: &[usize], groups: usize) -> Vec<u8> {
        let width = groups.div_ceil(8);
        let mut bytes = (groups as u32).to_le_bytes().to_vec();
        for group in 1..groups {
            bytes.extend_from_slice(&[2, b'a' + (group / 26) as u8, b'a' + (group % 26) as u8]);
        }
        let mut bitmaps = vec![0; PAIRS * width];
        for pair in pairs(b"abc") {
            for group in kept {
                bitmaps[pair * width + group / 8] |= 1 << (group % 8);
            }
        }
        bytes.extend_from_slice(&bitmaps);
        bytes
    }

    #[test]
    fn near_groups_join_and_spans_end_where_the_next_group_starts() {
        let words = 100 * WORDS - 7;
        let bytes = record(&[0, 9, 40, 99], 100);
        let spans = spans(&bytes, words, b"ABC").unwrap_or_default();
        let ends: Vec<_> = spans.iter().map(|s| (s.start, s.end, s.words)).collect();
        assert_eq!(
            ends,
            [
                (None, Some(&b"ak"[..]), 10 * WORDS),
                (Some(&b"bo"[..]), Some(&b"bp"[..]), WORDS),
                (Some(&b"dv"[..]), None, WORDS - 7),
            ]
        );
    }

    #[test]
    fn a_pair_that_no_group_holds_leaves_nothing_to_read() {
        assert_eq!(spans(&record(&[3], 20), 20 * WORDS, b"abcd"), Some(vec![]));
    }

    #[test]
    fn records_that_rule_out_little_or_fit_another_dictionary_are_not_used() {
        let words = 20 * WORDS;
        let most: Vec<_> = (0..11).collect();
        assert_eq!(spans(&record(&most, 20), words, b"abc"), None);
        let bytes = record(&[3], 20);
        assert!(spans(&bytes, words, b"abc").is_some());
        assert_eq!(spans(&bytes, words + 1, b"abc"), None);
        assert_eq!(spans(&bytes[..bytes.len() - 1], words, b"abc"), None);
        assert_eq!(spans(&[], words, b"abc"), None);
    }
}
