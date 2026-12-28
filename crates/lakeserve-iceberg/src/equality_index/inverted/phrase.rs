//! Exact phrase matches from Tantivy's native position streams.
//! Query terms retain their relative offsets even when a word repeats.

use datafusion::arrow::array::BooleanBufferBuilder;
use futures::{StreamExt, stream};
use parquet::arrow::arrow_reader::RowSelection;
use tantivy::postings::{Postings, SegmentPostings, TermInfo};
use tantivy::schema::IndexRecordOption;
use tantivy::{DocSet, TERMINATED};

use super::{FieldReader, MAX_POSITION_BYTES, MAX_POSTING_BYTES, MAX_POSTINGS, PAGE};

// Match the space tradeoff for single-word masks. Repeating a word
// requires another offset in the key but reads no additional bytes.
pub(super) fn cache_mask(terms: &[TermInfo], rows: usize) -> bool {
    let bytes = terms
        .iter()
        .enumerate()
        .filter(|(i, t)| !terms[..*i].contains(t))
        .map(|(_, t)| t.postings_range.len() + t.positions_range.len())
        .sum::<usize>();
    rows.div_ceil(8) <= PAGE.max(2 * bytes)
}

pub(super) fn within_budget(terms: &[TermInfo], mut bytes: usize) -> bool {
    // A basic segment has an empty positions range. Never treat missing
    // information or a truncated list as proof that a phrase is absent.
    let mut hits = MAX_POSTINGS;
    terms.len() >= 2
        && terms.iter().all(|info| {
            for (range, limit) in [
                (&info.postings_range, MAX_POSTING_BYTES),
                (&info.positions_range, MAX_POSITION_BYTES),
            ] {
                if range.is_empty() || range.len() > limit || range.len() > bytes {
                    return false;
                }
                bytes -= range.len();
            }
            if info.doc_freq as usize > hits {
                return false;
            }
            hits -= info.doc_freq as usize;
            true
        })
}

fn positions(postings: &mut SegmentPostings, offset: u32, out: &mut Vec<u32>) -> Option<()> {
    let count = postings.term_freq() as usize;
    // Bound scratch even for one enormous value filled with the same word.
    if !(1..=65_536).contains(&count) {
        return None;
    }
    postings.positions_with_offset(offset, out);
    (out.len() == count).then_some(())
}

async fn open_word(reader: &FieldReader, info: &TermInfo) -> Option<SegmentPostings> {
    reader
        .with_postings(
            info.postings_range.clone(),
            Some(info.positions_range.clone()),
            async {
                reader
                    .reader
                    .read_postings_from_terminfo(info, IndexRecordOption::WithFreqsAndPositions)
                    .ok()
            },
        )
        .await
}

pub(super) async fn selection(
    reader: &FieldReader,
    rows: usize,
    terms: Vec<TermInfo>,
) -> Option<RowSelection> {
    // Waiting a round trip per word can exhaust the scan deadline and force a
    // Parquet read after fetching nearly all the positions. All these words
    // are required and already within the phrase byte budget. Open up to four
    // distinct words at once, in order, under the scan's large-decode permit.
    let words = (0..terms.len()).filter(|&i| !terms[..i].contains(&terms[i]));
    let mut opened = stream::iter(words.map(|i| open_word(reader, &terms[i]))).buffered(4);

    // Shift each position to the corresponding end of the phrase. Equal
    // numbers in all streams then prove adjacency in the original order.
    let mut lists: Vec<(u32, SegmentPostings)> = Vec::with_capacity(terms.len());
    for (i, info) in terms.iter().enumerate() {
        let postings = if let Some(j) = terms[..i].iter().position(|term| term == info) {
            // Repeated words share the compressed buffers, even with no cache.
            lists[j].1.clone()
        } else {
            opened.next().await??
        };
        if postings.doc_freq() != info.doc_freq || postings.doc() as usize >= rows {
            return None;
        }
        lists.push(((terms.len() - 1 - i) as u32, postings));
    }
    lists.sort_unstable_by_key(|(_, postings)| postings.doc_freq());
    let ((offset, first), rest) = lists.split_first_mut()?;
    let mut candidates = Vec::new();
    let mut next = Vec::new();
    let mut bits = BooleanBufferBuilder::new(rows);
    bits.advance(rows);
    let mut doc = first.doc();
    let mut steps = 0usize;
    'docs: while doc != TERMINATED {
        steps += 1;
        if steps > first.doc_freq() as usize || doc as usize >= rows {
            return None;
        }
        if steps.is_multiple_of(8192) {
            tokio::task::yield_now().await;
        }
        // Only visit positions for documents containing every word.
        for (_, other) in rest.iter_mut() {
            if other.doc() < doc {
                other.seek(doc);
            }
            if other.doc() == TERMINATED {
                break 'docs;
            }
            if other.doc() > doc {
                doc = first.seek(other.doc());
                continue 'docs;
            }
        }
        positions(first, *offset, &mut candidates)?;
        for (shift, other) in rest.iter_mut() {
            positions(other, *shift, &mut next)?;
            let mut right = next.as_slice();
            candidates.retain(|left| {
                while right.first().is_some_and(|r| r < left) {
                    right = &right[1..];
                }
                right.first() == Some(left)
            });
            if candidates.is_empty() {
                break;
            }
        }
        if !candidates.is_empty() {
            bits.set_bit(doc as usize, true);
        }
        doc = first.advance();
    }
    Some(RowSelection::from_boolean_buffer(bits.finish()))
}
