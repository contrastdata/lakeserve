//! Exact phrase matches from Tantivy's native position streams.
//! Query terms retain their relative offsets even when a word repeats.

use std::ops::Range;

use datafusion::arrow::array::BooleanBufferBuilder;
use futures::{StreamExt, stream};
use parquet::arrow::arrow_reader::RowSelection;
use tantivy::positions::PositionReader;
use tantivy::postings::{BlockSegmentPostings, Postings, SegmentPostings, TermInfo};
use tantivy::schema::IndexRecordOption;
use tantivy::{DocSet, TERMINATED};

use super::{BLOCK, FieldReader, MAX_POSITION_BYTES, MAX_POSTING_BYTES, MAX_POSTINGS, PAGE};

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

/// The documents of one word of the phrase, in order, and where they hold it.
#[derive(Clone)]
enum Word {
    Blocks(Box<Blocks>),
    /// Skips the blocks between two documents, but adds up the frequencies before a document
    /// in its block for every one whose positions are read.
    Seeks(Box<SegmentPostings>),
}

/// Visits every block, so that the number of positions before a document is at hand.
#[derive(Clone)]
struct Blocks {
    postings: BlockSegmentPostings,
    positions: PositionReader,
    /// The current document in the current block.
    at: usize,
    /// The number of positions of all documents before the current one.
    before: u64,
}

impl Blocks {
    fn doc(&self) -> u32 {
        self.postings
            .docs()
            .get(self.at)
            .copied()
            .unwrap_or(TERMINATED)
    }

    /// Moves to the first document that is not before `target`.
    fn seek(&mut self, target: u32) -> u32 {
        while self.postings.docs().last().is_some_and(|&d| d < target) {
            self.skip(self.postings.docs().len());
            self.postings.advance();
            self.at = 0;
        }
        // Those before `target` in the block, which ends at or after it.
        let docs = &self.postings.docs()[self.at..];
        let ahead = docs.iter().take_while(|&&d| d < target).count();
        self.skip(self.at + ahead);
        self.doc()
    }

    fn skip(&mut self, to: usize) {
        let skipped = &self.postings.freqs()[self.at..to];
        self.before += skipped.iter().map(|&n| u64::from(n)).sum::<u64>();
        self.at = to;
    }
}

impl Word {
    /// The rarest word has `rarest` documents. Decoding a block takes about as long as
    /// adding up its frequencies a few times, which pays off if most blocks are visited.
    async fn open(reader: &FieldReader, info: &TermInfo, rarest: u32) -> Option<Self> {
        let option = IndexRecordOption::WithFreqsAndPositions;
        let positions = info.positions_range.clone();
        reader
            .with_postings(
                info.postings_range.clone(),
                Some(positions.clone()),
                async {
                    if info.doc_freq / BLOCK > rarest {
                        let postings = reader.reader.read_postings_from_terminfo(info, option);
                        return Some(Self::Seeks(Box::new(postings.ok()?)));
                    }
                    let postings = reader
                        .reader
                        .read_block_postings_from_terminfo(info, option)
                        .ok()?;
                    // Without frequencies there are no positions either.
                    if postings.freqs().len() != postings.docs().len() {
                        return None;
                    }
                    let positions = reader.positions.read_bytes_slice(positions).ok()?;
                    Some(Self::Blocks(Box::new(Blocks {
                        postings,
                        positions: PositionReader::open(positions).ok()?,
                        at: 0,
                        before: 0,
                    })))
                },
            )
            .await
    }

    fn doc_freq(&self) -> u32 {
        match self {
            Self::Blocks(word) => word.postings.doc_freq(),
            Self::Seeks(word) => word.doc_freq(),
        }
    }

    fn doc(&self) -> u32 {
        match self {
            Self::Blocks(word) => word.doc(),
            Self::Seeks(word) => word.doc(),
        }
    }

    fn seek(&mut self, target: u32) -> u32 {
        match self {
            Self::Blocks(word) => word.seek(target),
            Self::Seeks(word) => word.seek(target),
        }
    }

    /// Writes the positions in the current document to `out`, each `offset` further on.
    fn positions(&mut self, offset: u32, out: &mut Vec<u32>) -> Option<()> {
        let count = match self {
            Self::Blocks(word) => *word.postings.freqs().get(word.at)?,
            Self::Seeks(word) => word.term_freq(),
        } as usize;
        // Bound scratch even for one enormous value filled with the same word.
        if !(1..=65_536).contains(&count) {
            return None;
        }
        match self {
            Self::Blocks(word) => {
                out.clear();
                out.resize(count, 0);
                word.positions.read(word.before, out);
                // Each is stored as the distance from the one before.
                let mut position = offset;
                for out in out.iter_mut() {
                    position = position.checked_add(*out)?;
                    *out = position;
                }
            }
            Self::Seeks(word) => word.positions_with_offset(offset, out),
        }
        (out.len() == count).then_some(())
    }
}

/// The runs of rows that `selection` selects.
fn selected(selection: &RowSelection) -> impl Iterator<Item = Range<u32>> {
    let mut end = 0;
    selection.iter().filter_map(move |run| {
        let start = end;
        end += run.row_count as u32;
        (!run.skip && run.row_count > 0).then_some(start..end)
    })
}

/// The rows with the phrase of `terms`; those outside `among`, if given, are left out.
pub(super) async fn selection(
    reader: &FieldReader,
    rows: usize,
    terms: Vec<TermInfo>,
    among: Option<RowSelection>,
) -> Option<RowSelection> {
    let candidates = among.as_ref().map(RowSelection::row_count);
    let mut runs = among.as_ref().map(|among| selected(among).peekable());
    // Waiting a round trip per word can exhaust the scan deadline and force a
    // Parquet read after fetching nearly all the positions. All these words
    // are required and already within the phrase byte budget. Open up to four
    // distinct words at once, in order, under the scan's large-decode permit.
    let words = (0..terms.len()).filter(|&i| !terms[..i].contains(&terms[i]));
    let rarest = terms.iter().map(|info| info.doc_freq).min()?;
    // No more documents than there are candidates are looked for in each word.
    let rarest = candidates.map_or(rarest, |rows| rarest.min(rows as u32));
    let mut opened = stream::iter(words.map(|i| Word::open(reader, &terms[i], rarest))).buffered(4);

    // Shift each position to the corresponding end of the phrase. Equal
    // numbers in all streams then prove adjacency in the original order.
    let mut lists: Vec<(u32, Word)> = Vec::with_capacity(terms.len());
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
        if let Some(runs) = &mut runs {
            while runs.next_if(|run| run.end <= doc).is_some() {}
            let Some(run) = runs.peek() else { break };
            if run.start > doc {
                doc = first.seek(run.start);
                continue;
            }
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
        first.positions(*offset, &mut candidates)?;
        for (shift, other) in rest.iter_mut() {
            other.positions(*shift, &mut next)?;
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
        // Not past the end, which stands for no document.
        doc = first.seek(doc + 1);
    }
    Some(RowSelection::from_boolean_buffer(bits.finish()))
}
