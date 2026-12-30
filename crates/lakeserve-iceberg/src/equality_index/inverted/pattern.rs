//! Complete, bounded scans of an existing Tantivy term dictionary. The
//! Quickwit SSTable can fetch every block as one verified contiguous range.
//! A partial expansion can never exclude a row.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use futures::{StreamExt, stream};
use lakeserve_function::scalar::string::spark_regex::TokenPattern;
use tantivy::HasLen;
use tantivy::postings::TermInfo;
use tantivy::termdict::{TermDictionary, TermStreamer};

use super::pairs::{self, Span};
use super::{Block, FieldReader, Layout, Lists, MAX_PREFIX_POSTINGS, MAX_READ, PAGE, Page, Reader};

pub(super) const MAX_KEYS: usize = 1 << 18;
const MAX_MATCHES: usize = 64;
const MAX_RANGES: usize = 16;
const MAX_GAP: usize = 16 * PAGE;
const MAX_DICTIONARY: usize = 4 << 20;

tokio::task_local! {
    static READING_DICTIONARY: ();
}

// Only the complete stream may exceed the ordinary 256 KiB read cap.
// No point, prefix or postings lookup can opt into this larger budget.
pub(super) fn reading_dictionary(bytes: usize) -> bool {
    bytes <= MAX_DICTIONARY && READING_DICTIONARY.try_with(|_| ()).is_ok()
}

// Read short gaps first. Joining two adjacent lists costs exactly the
// intervening bytes before page rounding and saves one range request.
// Budget the lists before considering gaps so a wide gap never forces a
// Parquet scan when separate reads would have fitted.
fn posting_gap(terms: &[TermInfo], mut budget: usize) -> Option<usize> {
    if terms.len() < 2 {
        return Some(0);
    }
    let mut gaps = Vec::with_capacity(terms.len() - 1);
    let mut previous = None;
    for term in terms {
        budget = budget.checked_sub(term.postings_range.len())?;
        if let Some(end) = previous {
            gaps.push(term.postings_range.start.checked_sub(end)?);
        }
        previous = Some(term.postings_range.end);
    }
    gaps.sort_unstable();
    let mut runs = terms.len();
    let mut max_gap = 0;
    // Decode groups all gaps up to the same threshold, including ties.
    for group in gaps.chunk_by(|a, b| a == b) {
        let gap = group[0];
        if gap > MAX_GAP || gap * group.len() > budget {
            break;
        }
        budget -= gap * group.len();
        max_gap = gap;
        runs -= group.len();
    }
    (runs <= MAX_RANGES).then_some(max_gap)
}

pub(super) fn spans(terms: &[TermInfo], max_gap: usize) -> impl Iterator<Item = &[TermInfo]> {
    terms.chunk_by(move |left, right| {
        right
            .postings_range
            .start
            .saturating_sub(left.postings_range.end)
            <= max_gap
    })
}

impl Reader<'_> {
    pub(super) async fn expand_pattern(
        &self,
        column: &Arc<FieldReader>,
        matcher: &Arc<TokenPattern>,
        broad_patterns: &AtomicUsize,
    ) -> Option<Lists> {
        let (regex, expression) = matcher.cache_key();
        let mut key = self.key.clone();
        key.block = Block::Pattern {
            crc: self.crc,
            field: column.field.field_id,
            regex,
            expression: expression.into(),
        };
        // A complete empty expansion is a useful answer. A partial stream,
        // a limit, or an I/O failure must never become one.
        let page = self
            .cache
            .try_get_with(key, async {
                // After two overflows, only use expansions we already
                // have. Up to four other files can be in flight. A read
                // error or an incomplete dictionary never counts as one.
                if broad_patterns.load(Ordering::Relaxed) >= 2 {
                    return Err(());
                }
                let column = Arc::clone(column);
                let matcher = Arc::clone(matcher);
                let layout = self.layout;
                super::decode_work(column.reader.terms().num_terms(), async move {
                    expand(&column, layout, &matcher).await
                })
                .await
                .ok_or(())
            })
            .await
            .ok()?;
        let Page::Expansion(terms, gap) = page else {
            if matches!(page, Page::PatternBypass) {
                broad_patterns.fetch_add(1, Ordering::Relaxed);
            }
            return None;
        };
        Some(match terms.as_ref() {
            [] => Lists::Single(None),
            [term] => Lists::Single(Some(term.clone())),
            _ => Lists::Union(terms, gap),
        })
    }
}

async fn words<'a>(dictionary: &'a TermDictionary, span: &Span<'_>) -> Option<TermStreamer<'a>> {
    let mut range = dictionary.range();
    if let Some(start) = span.start {
        range = range.ge(start);
    }
    if let Some(end) = span.end {
        range = range.lt(end);
    }
    range.into_stream_async().await.ok()
}

async fn expand(column: &FieldReader, layout: Layout, matcher: &TokenPattern) -> Option<Page> {
    let dictionary = column.reader.terms();
    let expected = dictionary.num_terms();
    // An infix can require every block. Cap the transfer at a tenth of
    // the data file, with the same one-read floor as a prefix lookup.
    let limit = (layout.data_size / 10).clamp(MAX_READ as u64, MAX_DICTIONARY as u64);
    if expected > MAX_KEYS || dictionary.file_slice_for_range(.., None).len() as u64 > limit {
        return None;
    }
    // Without its letter pairs, or if they rule out little, read the whole dictionary.
    let record = match &column.pairs {
        Some(file) => file.read_bytes_async().await.ok(),
        None => None,
    };
    let spans = record
        .as_ref()
        .and_then(|bytes| pairs::spans(bytes, expected, matcher.required()))
        .unwrap_or_else(|| {
            vec![Span {
                start: None,
                end: None,
                words: expected,
            }]
        });
    let mut reads = Vec::with_capacity(spans.len());
    for span in &spans {
        reads.push(words(dictionary, span));
    }
    let streams = READING_DICTIONARY
        .scope((), stream::iter(reads).buffered(4).collect::<Vec<_>>())
        .await;
    let mut entries: Vec<TermInfo> = vec![];
    let mut documents = 0usize;
    for (span, stream) in spans.iter().zip(streams) {
        let mut stream = stream?;
        for i in 0..span.words {
            if i > 0 && i.is_multiple_of(8192) {
                tokio::task::yield_now().await;
            }
            let (term, hit) = stream.next()?;
            if !matcher.matches(term)? {
                continue;
            }
            documents = documents.checked_add(hit.doc_freq as usize)?;
            if hit.doc_freq == 0
                || hit.doc_freq as usize > layout.rows
                || hit.postings_range.is_empty()
                || entries
                    .last()
                    .is_some_and(|last| last.postings_range.end > hit.postings_range.start)
            {
                return None;
            }
            if entries.len() == MAX_MATCHES
                || (!entries.is_empty() && documents > MAX_PREFIX_POSTINGS)
            {
                return Some(Page::PatternBypass);
            }
            entries.push(hit.clone());
        }
        if stream.next().is_some() {
            return None;
        }
    }
    let budget = (layout.data_size / 32).clamp(MAX_READ as u64, 1 << 20) as usize;
    let gap = posting_gap(&entries, budget)?;
    Some(Page::Expansion(entries.into(), gap))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn posting_ranges_fit_the_budget_including_equal_gaps() {
        let term = |start| TermInfo {
            doc_freq: 10,
            postings_range: start..start + 100,
            positions_range: 0..0,
        };
        let four = [term(0), term(200), term(320), term(520)];
        assert_eq!(posting_gap(&four, 399), None);
        assert_eq!(posting_gap(&four, 400), Some(0));
        assert_eq!(posting_gap(&four, 420), Some(20));
        assert_eq!(posting_gap(&four, 619), Some(20));
        assert_eq!(spans(&four, 20).count(), 3);
        assert_eq!(posting_gap(&four, 620), Some(100));
        assert_eq!(spans(&four, 100).count(), 1);
        assert!(posting_gap(&[term(100), term(90)], 400).is_none());
        let spread = (0..=MAX_RANGES)
            .map(|i| term(i * (101 + MAX_GAP)))
            .collect::<Vec<_>>();
        assert_eq!(posting_gap(&spread, usize::MAX), None);
        assert_eq!(posting_gap(&spread[1..], usize::MAX), Some(0));
    }
}
