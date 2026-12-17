//! A file's runs have no deletes, sorting or stored columns. Merge their
//! Tantivy dictionaries in term order and concatenate each posting list
//! in run order. A single row offset per run replaces the two per-document
//! maps used by Tantivy's general segment merger.

use tantivy::directory::RamDirectory;
use tantivy::postings::{InvertedIndexSerializer, Postings};
use tantivy::schema::IndexRecordOption;
use tantivy::termdict::TermMerger;
use tantivy::{DocSet, Index, SegmentReader, TERMINATED};

use super::{MAX_POSITIONS, Run, finish_segment, inverted};

pub(super) fn merge(
    runs: &[Run],
    dir: &RamDirectory,
    frequent: &mut inverted::Frequent,
) -> Option<Index> {
    let first = &runs.first()?.index;
    let schema = first.schema();
    let mut readers = Vec::with_capacity(runs.len());
    let mut rows = 0u32;
    for run in runs {
        if run.index.schema() != schema || run.index.settings().sort_by_field.is_some() {
            return None;
        }
        let segments = run.index.searchable_segments().ok()?;
        let [segment] = segments.as_slice() else {
            return None;
        };
        let reader = SegmentReader::open(segment).ok()?;
        if reader.has_deletes() || reader.max_doc() as usize != run.rows {
            return None;
        }
        // Include nulls and rows with no terms in the next run's offset.
        let base = rows;
        rows = rows.checked_add(reader.max_doc())?;
        readers.push((base, reader));
    }

    let index = Index::create(dir.clone(), schema.clone(), first.settings().clone()).ok()?;
    let segment = index.new_segment().with_max_doc(rows);
    let mut serializer = InvertedIndexSerializer::open(&segment).ok()?;
    let mut deltas = Vec::new();
    for (field, entry) in schema.fields() {
        if entry.is_fast() || entry.is_stored() || entry.has_fieldnorms() {
            return None;
        }
        let record = entry.field_type().get_index_record_option()?;
        let positional = match record {
            IndexRecordOption::Basic => false,
            IndexRecordOption::WithFreqsAndPositions => true,
            _ => return None,
        };
        let columns = readers
            .iter()
            .map(|(_, r)| r.inverted_index(field).ok())
            .collect::<Option<Vec<_>>>()?;
        let tokens = columns.iter().map(|c| c.total_num_tokens()).sum();
        let streams = columns
            .iter()
            .map(|c| c.terms().stream().ok())
            .collect::<Option<Vec<_>>>()?;
        let mut terms = TermMerger::new(streams);
        let mut out = serializer.new_field(field, tokens, None).ok()?;
        deltas.clear();
        while terms.advance() {
            let docs = terms
                .current_segment_ords_and_term_infos()
                .map(|(_, info)| info.doc_freq)
                .sum();
            out.new_term(terms.key(), docs, positional).ok()?;
            let mut written = 0;
            let mut previous = None;
            // TermMerger returns matching segments in increasing ordinal order.
            for (i, info) in terms.current_segment_ords_and_term_infos() {
                let mut postings = columns[i].read_postings_from_terminfo(&info, record).ok()?;
                let (base, reader) = &readers[i];
                while postings.doc() != TERMINATED {
                    let id = postings.doc();
                    if id >= reader.max_doc() || previous.is_some_and(|p| p >= base + id) {
                        return None;
                    }
                    if positional {
                        position_deltas(&mut postings, &mut deltas)?;
                    }
                    out.write_doc(base + id, deltas.len() as u32, &deltas);
                    previous = Some(base + id);
                    written += 1;
                    postings.advance();
                }
            }
            if written != docs {
                return None;
            }
            out.close_term().ok()?;
            // Only the file-wide whole-token proof survives sealing the runs.
            frequent.consider(field, terms.key(), docs, false);
        }
        out.close().ok()?;
    }
    serializer.close().ok()?;
    finish_segment(&segment)?;
    Some(index)
}

fn position_deltas(postings: &mut impl Postings, deltas: &mut Vec<u32>) -> Option<()> {
    let n = postings.term_freq() as usize;
    if !(1..=MAX_POSITIONS).contains(&n) {
        return None;
    }
    postings.positions(deltas);
    if deltas.len() != n {
        return None;
    }
    // Tantivy reads absolute positions and writes per-row deltas.
    for j in (1..n).rev() {
        deltas[j] = deltas[j].checked_sub(deltas[j - 1])?;
    }
    Some(())
}
