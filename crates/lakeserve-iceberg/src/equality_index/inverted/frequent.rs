//! An optional resident file in the existing checked Tantivy directory.
//! It contains copies of exact dictionary entries only. A miss says nothing
//! about membership. Prefix enumeration always uses the full dictionary.

use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::sync::Arc;

use tantivy::InvertedIndexReader;
use tantivy::directory::OwnedBytes;
use tantivy::postings::TermInfo;
use tantivy::schema::Field;

use super::{MAX_DIRECTORY, MAX_PAYLOAD, put_size, take, take_size};

pub(super) const NAME: &str = "lakeserve.frequent-v1";
const TERMS: usize = 256;
const MAX_KEY: usize = 48;
pub(super) const MAX_BYTES: usize = 8 << 10;
// The low bits hold the field ordinal (at most 15). The high bit proves
// that every occurrence of this particular word fills its entire value.
const WHOLE_VALUE: u8 = 0x80;
// Field and flag, key length, document frequency, posting and position
// byte ranges. The latter is 0..0 for basic fields.
const ENTRY: usize = 2 + 5 * 4;

#[derive(Default)]
pub(crate) struct Frequent {
    // A single bound for the segment, irrespective of column count. The
    // writer's fixed scratch allowance covers the heap and copied keys.
    words: BinaryHeap<Reverse<(u32, u8, Vec<u8>)>>,
}

impl Frequent {
    pub(crate) fn consider(&mut self, field: Field, key: &[u8], docs: u32, whole: bool) {
        if docs < 1024 || key.len() > MAX_KEY {
            return;
        }
        if self.words.len() == TERMS {
            if self
                .words
                .peek()
                .is_some_and(|Reverse((n, _, _))| *n >= docs)
            {
                return;
            }
            self.words.pop();
        }
        let tag = field.field_id() as u8 | if whole { WHOLE_VALUE } else { 0 };
        self.words.push(Reverse((docs, tag, key.to_vec())));
    }

    pub(super) fn encode(
        self,
        readers: &[Arc<InvertedIndexReader>],
        header_len: usize,
        initial: usize,
    ) -> Option<Vec<u8>> {
        // Leave room for the entry and trailer. Never force a second GET.
        // Larger files already need one more range for the directory.
        let room = if header_len >= initial {
            MAX_DIRECTORY
        } else {
            initial
        };
        let limit = (room - 1024).checked_sub(header_len)?.min(MAX_BYTES);
        let mut buf = Vec::new();
        for Reverse((docs, tag, key)) in self.words.into_sorted_vec() {
            if buf.len() + ENTRY + key.len() > limit {
                break;
            }
            // Use Tantivy's actual offsets. These are unrelated to the
            // physical order of terms in this small, frequency-ordered file.
            let field = tag & !WHOLE_VALUE;
            let info = readers.get(field as usize)?.terms().get(&key).ok()??;
            if info.doc_freq != docs || info.postings_range.is_empty() {
                return None;
            }
            buf.extend_from_slice(&[tag, key.len() as u8]);
            buf.extend_from_slice(&docs.to_le_bytes());
            put_size(&mut buf, info.postings_range.start)?;
            put_size(&mut buf, info.postings_range.end)?;
            put_size(&mut buf, info.positions_range.start)?;
            put_size(&mut buf, info.positions_range.end)?;
            buf.extend_from_slice(&key);
        }
        (!buf.is_empty()).then_some(buf)
    }
}

// Store slices of the checked tail in key order, without copying the keys
// or retaining a TermInfo allocation per entry.
#[derive(Default)]
pub(crate) struct Dictionary(Vec<OwnedBytes>);

impl Dictionary {
    pub(crate) fn size(&self) -> usize {
        self.0.capacity() * size_of::<OwnedBytes>()
    }

    fn entry(&self, key: &[u8]) -> Option<&OwnedBytes> {
        let i = self
            .0
            .binary_search_by(|entry| entry[ENTRY..].cmp(key))
            .ok()?;
        self.0.get(i)
    }

    pub(super) fn is_whole_value(&self, key: &[u8]) -> bool {
        self.entry(key)
            .is_some_and(|entry| entry[0] & WHOLE_VALUE != 0)
    }

    pub(super) fn find(&self, key: &[u8]) -> Option<TermInfo> {
        let mut data = self.entry(key)?.slice(2..ENTRY);
        Some(TermInfo {
            doc_freq: take_size(&mut data)? as u32,
            postings_range: take_size(&mut data)?..take_size(&mut data)?,
            positions_range: take_size(&mut data)?..take_size(&mut data)?,
        })
    }
}

pub(super) fn decode(mut bytes: OwnedBytes, fields: &mut [Dictionary], rows: usize) -> Option<()> {
    if bytes.len() > MAX_BYTES {
        return None;
    }
    let mut remaining = TERMS;
    while !bytes.is_empty() {
        remaining = remaining.checked_sub(1)?;
        let field = fields.get_mut((bytes[0] & !WHOLE_VALUE) as usize)?;
        let len = *bytes.get(1)? as usize;
        let entry = take(&mut bytes, ENTRY + len)?;
        let mut data = entry.slice(2..ENTRY);
        let docs = take_size(&mut data)?;
        let start = take_size(&mut data)?;
        let end = take_size(&mut data)?;
        let positions = take_size(&mut data)?..take_size(&mut data)?;
        if len > MAX_KEY
            || !(1..=rows).contains(&docs)
            || start >= end
            || end > MAX_PAYLOAD
            || positions.start > positions.end
            || positions.end > MAX_PAYLOAD
        {
            return None;
        }
        field.0.push(entry);
    }
    for field in fields {
        field.0.sort_unstable_by(|a, b| a[ENTRY..].cmp(&b[ENTRY..]));
        if field
            .0
            .windows(2)
            .any(|pair| pair[0][ENTRY..] == pair[1][ENTRY..])
        {
            return None;
        }
    }
    Some(())
}
