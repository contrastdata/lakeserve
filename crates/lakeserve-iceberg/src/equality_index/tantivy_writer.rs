//! One published segment in Parquet row order. Large files can build and
//! release their input in runs, merging in memory before the one upload.

use std::hash::Hash;
use std::path::Path;

use datafusion::execution::memory_pool::MemoryReservation;
use datafusion_common::HashMap;
use lakeserve_function::scalar::string::has_token::words;
use tantivy::directory::{Directory, RamDirectory, TerminatingWrite};
use tantivy::fastfield::FastFieldsWriter;
use tantivy::fieldnorm::FieldNormsSerializer;
use tantivy::index::{Segment, SegmentComponent};
use tantivy::postings::InvertedIndexSerializer;
use tantivy::schema::{
    Field, IndexRecordOption, NumericOptions, Schema, TextFieldIndexing, TextOptions,
};
use tantivy::store::StoreWriter;
use tantivy::tokenizer::{MAX_TOKEN_LEN, SimpleTokenizer, TokenizerManager};
use tantivy::{HasLen, Index, TantivyDocument};

use super::codec::Layout;
use super::writer::reserve;
use super::{Analyzer, IndexedField, inverted};

mod stack;

const MAX_POSITIONS: usize = 65_536;
const NULL: u32 = u32::MAX;
const MAX_INPUT_BYTES: usize = 256 << 20;
pub(super) const MAX_BUILD_BYTES: usize = 768 << 20;
// The final merge holds compressed input and output at the same time.
// This ceiling includes the reservations for all retained input runs.
const MAX_MERGE_BYTES: usize = 1280 << 20;

#[derive(Debug)]
pub(super) enum Values {
    Numbers(Vec<Option<i64>>),
    Strings {
        kind: Analyzer,
        lengths: Vec<u32>,
        data: String,
    },
}

fn append_string(
    data: &mut String,
    value: &str,
    memory: &MemoryReservation,
    limit: usize,
) -> Option<()> {
    let needed = data.len().checked_add(value.len())?;
    if needed > data.capacity() {
        let target = needed.max(2 * data.capacity()).min(MAX_INPUT_BYTES);
        if needed > target {
            return None;
        }
        let growth = target - data.capacity();
        if memory.size() + growth > limit {
            return None;
        }
        memory.try_grow_optional(growth).ok()?;
        data.try_reserve_exact(target - data.len()).ok()?;
    }
    data.push_str(value);
    Some(())
}

impl Values {
    pub(super) fn input_bytes(&self) -> usize {
        match self {
            Self::Numbers(values) => values.len() * size_of::<Option<i64>>(),
            Self::Strings { lengths, data, .. } => lengths.len() * size_of::<u32>() + data.len(),
        }
    }

    pub(super) fn new(kind: Analyzer) -> Self {
        match kind {
            Analyzer::Integer => Self::Numbers(Vec::new()),
            _ => Self::Strings {
                kind,
                lengths: Vec::new(),
                data: String::new(),
            },
        }
    }

    pub(super) fn strings<'a>(
        &mut self,
        values: impl ExactSizeIterator<Item = Option<&'a str>>,
        memory: &MemoryReservation,
        limit: usize,
    ) -> Option<()> {
        let Self::Strings {
            kind,
            lengths,
            data,
        } = self
        else {
            return None;
        };
        reserve(lengths, values.len(), memory, limit)?;
        for value in values {
            let Some(value) = value else {
                lengths.push(NULL);
                continue;
            };
            // Tantivy silently discards oversized tokens. A published index
            // must never turn such a value into a false negative.
            if value.len() > MAX_TOKEN_LEN
                && (*kind == Analyzer::String
                    || value
                        .split(|c: char| !c.is_alphanumeric())
                        .any(|token| token.len() > MAX_TOKEN_LEN))
            {
                return None;
            }
            append_string(data, value, memory, limit)?;
            lengths.push(u32::try_from(value.len()).ok()?);
        }
        Some(())
    }

    pub(super) fn append(
        &mut self,
        other: Self,
        memory: &MemoryReservation,
        limit: usize,
    ) -> Option<()> {
        match (self, other) {
            (Self::Numbers(values), Self::Numbers(group)) => {
                reserve(values, group.len(), memory, limit)?;
                values.extend(group);
            }
            (
                Self::Strings { lengths, data, .. },
                Self::Strings {
                    lengths: group,
                    data: more,
                    ..
                },
            ) => {
                reserve(lengths, group.len(), memory, limit)?;
                append_string(data, &more, memory, limit)?;
                lengths.extend(group);
            }
            _ => return None,
        }
        Some(())
    }

    fn kind(&self, rows: usize) -> Option<Analyzer> {
        match self {
            Self::Numbers(values) if values.len() == rows => Some(Analyzer::Integer),
            Self::Strings { kind, lengths, .. } if lengths.len() == rows => Some(*kind),
            _ => None,
        }
    }

    // Scalar keys do not benefit from word positions. Look only as far
    // as the first multi-word value. Never infer whole-token equality here.
    fn needs_positions(&self) -> bool {
        let Self::Strings {
            kind: Analyzer::Text,
            lengths,
            data,
        } = self
        else {
            return false;
        };
        let mut offset = 0;
        lengths.iter().any(|&n| {
            if n == NULL {
                return false;
            }
            let start = offset;
            offset += n as usize;
            words(&data[start..offset]).nth(1).is_some()
        })
    }

    #[cfg(test)]
    fn segment(
        self,
        dir: &RamDirectory,
        rows: usize,
        work: &MemoryReservation,
        budget: usize,
    ) -> Option<(Vec<inverted::FieldInfo>, Index)> {
        segment(
            vec![(1, self)],
            dir,
            rows,
            work,
            budget,
            &mut Default::default(),
            None,
        )
    }
}

pub(super) fn encode(
    columns: Vec<(i32, Values)>,
    layout: Layout,
    memory: MemoryReservation,
    limit: usize,
) -> Option<(Vec<u8>, MemoryReservation)> {
    let dir = RamDirectory::create();
    let work = memory.new_empty();
    let budget = limit.min(MAX_BUILD_BYTES).checked_sub(memory.size())?;
    let mut frequent = inverted::Frequent::default();
    let (fields, index) = segment(
        columns,
        &dir,
        layout.rows,
        &work,
        budget,
        &mut frequent,
        None,
    )?;
    drop(memory);
    pack(layout, fields, index, dir, frequent, work, limit)
}

/// A completed input run has no retained scalars, Arrow buffers or upload.
/// Only the file appender constructs these, in physical row group order.
#[derive(Debug)]
pub(super) struct Run {
    index: Index,
    fields: Vec<inverted::FieldInfo>,
    largest_component: usize,
    pub(super) rows: usize,
    pub(super) memory: MemoryReservation,
}

impl Run {
    pub(super) fn build(
        columns: Vec<(i32, Values)>,
        rows: usize,
        memory: MemoryReservation,
        available: usize,
        previous: Option<&Self>,
    ) -> Option<Self> {
        let work = memory.new_empty();
        let dir = RamDirectory::create();
        let budget = available.checked_sub(memory.size())?;
        let (fields, index) = segment(
            columns,
            &dir,
            rows,
            &work,
            budget,
            &mut Default::default(),
            previous,
        )?;
        drop(memory);
        // Include reader and segment metadata alongside the compressed data.
        let retained = dir.total_mem_usage() + (64 << 10);
        charge(&work, retained, available)?;
        // These are in-memory file lengths. No component is copied or decoded.
        let mut largest_component = 0;
        for path in index.directory().list_managed_files() {
            largest_component = largest_component.max(dir.open_read(&path).ok()?.len());
        }
        Some(Self {
            index,
            fields,
            largest_component,
            rows,
            memory: work.split(retained),
        })
    }
}

/// Keep inputs charged until the merged segment is complete. Allow a
/// reader per run and twice the compressed size for growing output buffers.
/// The serializer grows one component at a time, so only that buffer needs
/// space for its old allocation as well. Sum the largest component of
/// each run even when different components dominate different runs.
fn reserve_merge(
    work: &MemoryReservation,
    inputs: usize,
    retained: usize,
    overlap: usize,
    limit: usize,
) -> Option<()> {
    // Scratch still has at most 1/8 of the pool. Enforce the combined
    // 1/6 ceiling independently of the distribution of component sizes.
    let combined = MAX_MERGE_BYTES.min(limit.saturating_add(limit / 3));
    let available = limit.min(combined.checked_sub(retained)?);
    let scratch = (4 << 20) + (inputs << 20) + retained * 2 + overlap;
    charge(work, scratch, available)
}

/// Keep a whole-value proof only when it holds across every run.
pub(super) fn merge(
    runs: Vec<Run>,
    layout: Layout,
    limit: usize,
) -> Option<(Vec<u8>, MemoryReservation)> {
    let limit = limit.min(MAX_MERGE_BYTES);
    let work = runs.first()?.memory.new_empty();
    let mut fields = runs.first()?.fields.clone();
    let mut bytes = 0;
    let mut rows = 0;
    for run in &runs {
        if fields.len() != run.fields.len() {
            return None;
        }
        for (field, other) in fields.iter_mut().zip(&run.fields) {
            if field.field != other.field {
                return None;
            }
            field.whole_tokens &= other.whole_tokens;
        }
        rows += run.rows;
        bytes += run.memory.size();
    }
    if rows != layout.rows {
        return None;
    }
    let overlap = runs.iter().map(|run| run.largest_component).sum();
    reserve_merge(&work, runs.len(), bytes, overlap, limit)?;
    let dir = RamDirectory::create();
    let mut frequent = inverted::Frequent::default();
    let index = stack::merge(&runs, &dir, &mut frequent)?;
    drop(runs);
    pack(layout, fields, index, dir, frequent, work, limit)
}

fn pack(
    layout: Layout,
    fields: Vec<inverted::FieldInfo>,
    index: Index,
    dir: RamDirectory,
    frequent: inverted::Frequent,
    work: MemoryReservation,
    limit: usize,
) -> Option<(Vec<u8>, MemoryReservation)> {
    // The serialized bundle must fit next to the in-memory segment.
    charge(
        &work,
        dir.total_mem_usage().checked_mul(2)? + (1 << 20),
        limit,
    )?;
    let bytes = inverted::encode(layout, &fields, &index, &dir, frequent)?;
    drop(index);
    drop(dir);
    charge(&work, bytes.capacity(), limit)?;
    let output = work.split(bytes.capacity());
    Some((bytes, output))
}

/// Serialize all fields into one segment in Iceberg field-ID order. Only
/// one column's term table and scratch postings are live at a time.
fn segment(
    columns: Vec<(i32, Values)>,
    dir: &RamDirectory,
    rows: usize,
    work: &MemoryReservation,
    budget: usize,
    frequent: &mut inverted::Frequent,
    previous: Option<&Run>,
) -> Option<(Vec<inverted::FieldInfo>, Index)> {
    let mut fields = columns
        .iter()
        .map(|(id, values)| {
            Some(inverted::FieldInfo {
                field: IndexedField {
                    field_id: *id,
                    kind: values.kind(rows)?,
                },
                whole_tokens: false,
            })
        })
        .collect::<Option<Vec<_>>>()?;
    let base = (4 << 20) + rows * 12;
    charge(work, base, budget)?;
    // Tantivy merges like schemas. The first run chooses the physical
    // representation for the file. Later runs still tokenize every row
    // even when phrases will need a SQL recheck.
    let positions: Vec<_> = if let Some(run) = previous {
        let schema = run.index.schema();
        if schema.num_fields() != fields.len() {
            return None;
        }
        schema
            .fields()
            .map(|(_, field)| {
                field
                    .field_type()
                    .get_index_record_option()
                    .is_some_and(|o| o.has_positions())
            })
            .collect()
    } else {
        columns
            .iter()
            .map(|(_, values)| values.needs_positions())
            .collect()
    };
    let index = create_index(dir, &fields, &positions)?;
    let segment = index.new_segment().with_max_doc(u32::try_from(rows).ok()?);
    let mut serializer = InvertedIndexSerializer::open(&segment).ok()?;
    for (ordinal, ((_, values), info)) in columns.into_iter().zip(&mut fields).enumerate() {
        let field = Field::from_field_id(ordinal as u32);
        let retained = base + dir.total_mem_usage();
        match values {
            Values::Numbers(values) => {
                let mut column = Column::new(work, retained, budget);
                for (row, value) in values.into_iter().enumerate() {
                    if let Some(n) = value {
                        // Tantivy orders signed values by mapping them to u64.
                        column.push(tantivy::i64_to_u64(n).to_be_bytes(), row as u32)?;
                    }
                }
                column.write(&mut serializer, field, dir, frequent, None)?;
            }
            Values::Strings {
                data,
                lengths,
                kind,
            } => {
                let mut column = Column::new(work, retained, budget);
                column.positional = positions[ordinal];
                let mut offset = 0;
                // If every non-null value is one complete token, the same
                // postings also prove whole-string equality for this file.
                info.whole_tokens = kind == Analyzer::Text;
                for (row, &len) in lengths.iter().enumerate() {
                    if len == NULL {
                        continue;
                    }
                    let value = data.get(offset..offset + len as usize)?;
                    offset += len as usize;
                    if kind == Analyzer::Text {
                        info.whole_tokens &= column.tokenize(value, row as u32)?;
                    } else {
                        column.push(value.as_bytes(), row as u32)?;
                    }
                }
                if offset != data.len() {
                    return None;
                }
                let check = kind == Analyzer::Text && !info.whole_tokens;
                column.write(
                    &mut serializer,
                    field,
                    dir,
                    frequent,
                    check.then_some(&lengths),
                )?;
            }
        }
    }
    serializer.close().ok()?;
    finish_segment(&segment)?;
    Some((fields, index))
}

fn create_index(
    dir: &RamDirectory,
    fields: &[inverted::FieldInfo],
    positions: &[bool],
) -> Option<Index> {
    let mut schema = Schema::builder();
    let tokenizers = TokenizerManager::default();
    // The default analyzer also lowercases and drops long terms.
    tokenizers.register("simple", SimpleTokenizer::default());
    for (info, &positional) in fields.iter().zip(positions) {
        let name = if fields.len() == 1 {
            "value".to_owned()
        } else {
            format!("field_{}", info.field.field_id)
        };
        match info.field.kind {
            Analyzer::Integer => {
                schema.add_i64_field(&name, NumericOptions::default().set_indexed());
            }
            kind => {
                let tokenizer = if kind == Analyzer::Text {
                    "simple"
                } else {
                    "raw"
                };
                let indexing = TextFieldIndexing::default()
                    .set_tokenizer(tokenizer)
                    .set_index_option(if positional {
                        IndexRecordOption::WithFreqsAndPositions
                    } else {
                        IndexRecordOption::Basic
                    })
                    .set_fieldnorms(false);
                schema.add_text_field(&name, TextOptions::default().set_indexing_options(indexing));
            }
        }
    }
    Index::builder()
        .schema(schema.build())
        .tokenizers(tokenizers)
        .open_or_create(dir.clone())
        .ok()
}

/// Keep the ordinary Tantivy segment contract, including a document for every
/// physical position. Only postings carry values. No compression thread or
/// per-document field sort is needed for an empty store and empty fast fields.
fn finish_segment(segment: &Segment) -> Option<()> {
    let index = segment.index();
    let settings = index.settings();
    let schema = segment.schema();
    let mut store = StoreWriter::new(
        segment.open_write(SegmentComponent::Store).ok()?,
        settings.docstore_compression,
        settings.docstore_blocksize,
        false,
    )
    .ok()?;
    let mut fast =
        FastFieldsWriter::from_schema_and_tokenizer_manager(&schema, TokenizerManager::new())
            .ok()?;
    let empty = TantivyDocument::default();
    for _ in 0..segment.meta().max_doc() {
        store.store(&empty, &schema).ok()?;
        fast.add_document(&empty).ok()?;
    }
    store.close().ok()?;
    let mut output = segment.open_write(SegmentComponent::FastFields).ok()?;
    fast.serialize(&mut output, None).ok()?;
    output.terminate().ok()?;
    FieldNormsSerializer::from_write(segment.open_write(SegmentComponent::FieldNorms).ok()?)
        .ok()?
        .close()
        .ok()?;

    let mut meta = index.load_metas().ok()?;
    meta.segments.push(segment.meta().clone());
    index
        .directory()
        .atomic_write(Path::new("meta.json"), &serde_json::to_vec(&meta).ok()?)
        .ok()
}

fn charge(work: &MemoryReservation, target: usize, budget: usize) -> Option<()> {
    if target > budget {
        return None;
    }
    if target > work.size() {
        work.try_grow_optional(target - work.size()).ok()?;
    }
    Some(())
}

/// A contiguous run fits entirely inline. When a gap appears, store the
/// run length minus one, then successive positive row deltas as variable
/// length integers. This scratch buffer never becomes part of the file.
struct Hits {
    first: u32,
    last: u32,
    // Position inside the first row. Keep singletons inline even on text.
    first_position: u32,
    // A slot in Column::gaps, allocated only after an inline run fills.
    slot: u32,
}

const NO_GAPS: u32 = u32::MAX;
const NO_POSITION: u32 = u32::MAX;

impl Hits {
    fn delta(bytes: &mut Vec<u8>, mut value: u32) {
        while value >= 128 {
            bytes.push(value as u8 | 128);
            value >>= 7;
        }
        bytes.push(value as u8);
    }

    fn emit(
        self,
        gaps: &mut [Vec<u8>],
        positions: &mut Vec<u32>,
        mut emit: impl FnMut(u32, &[u32]),
    ) -> Option<()> {
        let mut bytes = if self.slot == NO_GAPS {
            Vec::new()
        } else {
            std::mem::take(gaps.get_mut(self.slot as usize)?)
        }
        .into_iter();
        let mut next = || {
            let mut value = 0;
            for shift in (0..32).step_by(7) {
                let byte = bytes.next()?;
                value |= u32::from(byte & 127) << shift;
                if byte < 128 {
                    return Some(value);
                }
            }
            None
        };
        if self.first_position != NO_POSITION {
            // A zero row delta repeats the term in the same document.
            // Tantivy takes a separate list of position deltas per row.
            let mut row = self.first;
            let mut last = self.first_position;
            positions.clear();
            positions.push(last);
            while let Some(delta) = next() {
                let position = next()?;
                if delta != 0 {
                    emit(row, positions);
                    positions.clear();
                    row += delta;
                    last = 0;
                }
                if positions.len() == MAX_POSITIONS {
                    return None;
                }
                positions.push(position.checked_sub(last)?);
                last = position;
            }
            emit(row, positions);
            return (row == self.last).then_some(());
        }
        let mut row = next().map_or(self.last, |n| self.first + n);
        for id in self.first..=row {
            emit(id, &[]);
        }
        while let Some(delta) = next() {
            row += delta;
            emit(row, &[]);
        }
        (row == self.last).then_some(())
    }
}

/// Build a field directly from the column, borrowing string keys.
/// Tantivy still writes the dictionary, skip data, and compressed postings.
struct Column<'a, K> {
    terms: HashMap<K, Hits>,
    gaps: Vec<Vec<u8>>,
    tokens: u64,
    positional: bool,
    work: &'a MemoryReservation,
    base: usize,
    heap: usize,
    table: usize,
    budget: usize,
}

impl<'a, K: AsRef<[u8]> + Hash + Ord> Column<'a, K> {
    fn new(work: &'a MemoryReservation, base: usize, budget: usize) -> Self {
        Self {
            terms: HashMap::new(),
            gaps: Vec::new(),
            tokens: 0,
            positional: false,
            work,
            base,
            heap: 0,
            table: 0,
            budget,
        }
    }

    fn push(&mut self, key: K, row: u32) -> Option<()> {
        self.record(key, row, NO_POSITION)
    }

    fn record(&mut self, key: K, row: u32, position: u32) -> Option<()> {
        let mut fresh = false;
        let full = self.terms.len() == self.terms.capacity();
        // Only a new term needs a larger table. Avoid denying a duplicate
        // (or rehashing all terms) when the table exactly fills its budget.
        let hits = if full && let Some(hits) = self.terms.get_mut(&key) {
            hits
        } else {
            if full {
                // Hashbrown doubles on growth. Allow both tables to coexist.
                let peak = self.table * 3 + 1024;
                charge(self.work, self.base + self.heap + peak, self.budget)?;
                self.terms.try_reserve(1).ok()?;
                self.table = self.terms.allocation_size();
            }
            self.terms.entry(key).or_insert_with(|| {
                fresh = true;
                Hits {
                    first: row,
                    last: row,
                    first_position: position,
                    slot: NO_GAPS,
                }
            })
        };
        self.tokens += 1;
        let gap = row - hits.last;
        if fresh || (gap == 0 && !self.positional) {
            return Some(());
        }
        if self.positional || gap > 1 || hits.slot != NO_GAPS {
            if hits.slot == NO_GAPS {
                let len = self.gaps.len();
                if self.gaps.capacity() == len {
                    let target = (len * 2).max(4);
                    charge(
                        self.work,
                        self.base + self.table + self.heap + target * size_of::<Vec<u8>>(),
                        self.budget,
                    )?;
                    self.gaps.try_reserve_exact(target - len).ok()?;
                    self.heap += (self.gaps.capacity() - len) * size_of::<Vec<u8>>();
                }
                hits.slot = u32::try_from(len).ok()?;
                self.gaps.push(Vec::new());
            }
            // At most five bytes per u32. The first gap also writes the length
            // of the initial run. Charge before allocating, including overlap
            // with the previous buffer while growing.
            let bytes = &mut self.gaps[hits.slot as usize];
            let needed = if self.positional && gap < 128 && position < 128 {
                2
            } else if self.positional || bytes.is_empty() {
                10
            } else if gap < 128 {
                1
            } else {
                5
            };
            if bytes.capacity() - bytes.len() < needed {
                let old = bytes.capacity();
                let next = (old * 2).max(16);
                charge(
                    self.work,
                    self.base + self.table + self.heap + next,
                    self.budget,
                )?;
                bytes.try_reserve_exact(next - bytes.len()).ok()?;
                self.heap += bytes.capacity() - old;
            }
            if !self.positional && bytes.is_empty() {
                Hits::delta(bytes, hits.last - hits.first);
            }
            Hits::delta(bytes, gap);
            if self.positional {
                Hits::delta(bytes, position);
            }
        }
        hits.last = row;
        Some(())
    }

    fn write(
        mut self,
        serializer: &mut InvertedIndexSerializer,
        field: Field,
        dir: &RamDirectory,
        frequent: &mut inverted::Frequent,
        value_lengths: Option<&[u32]>,
    ) -> Option<()> {
        if !self.terms.is_empty() {
            let num_terms = self.terms.len();
            let sort_bytes = num_terms * size_of::<(K, Hits)>();
            let base = self.base + self.heap + sort_bytes;
            charge(self.work, base + self.table, self.budget)?;
            let mut ordered = Vec::new();
            ordered.try_reserve_exact(num_terms).ok()?;
            ordered.extend(self.terms);
            ordered.sort_unstable_by(|a, b| a.0.cmp(&b.0));
            // Check live writer capacity in batches. A conservative estimate
            // for every term at once would reject large columns that compress
            // well. RamDirectory counts active writers, including spare capacity.
            let mut headroom = 0;
            let mut live = base;
            let mut out = serializer.new_field(field, self.tokens, None).ok()?;
            let mut positions = Vec::new();
            for (term, hits) in ordered {
                // The inline run takes five skip bytes per 128 postings,
                // plus a first block and a partial tail. Further docs need
                // at most four bytes each with the file's 24-bit row cap.
                let (len, capacity) = self
                    .gaps
                    .get(hits.slot as usize)
                    .map_or((0, 0), |v| (v.len(), v.capacity()));
                let pending =
                    term.as_ref().len() + 1024 + (hits.last - hits.first) as usize / 16 + 4 * len;
                if pending > headroom {
                    headroom = pending.max(128 << 10);
                    let peak = live + 2 * (dir.total_mem_usage() + headroom);
                    charge(self.work, peak, self.budget)?;
                }
                headroom -= pending;
                live -= capacity;
                out.new_term(term.as_ref(), 0, self.positional).ok()?;
                let mut docs = 0;
                // A word is a byte slice of the original string. Equal
                // lengths on every posting prove equality with the whole
                // value, even if other rows contain separators.
                let mut whole = value_lengths.is_some();
                hits.emit(&mut self.gaps, &mut positions, |row, positions| {
                    docs += 1;
                    if whole && let Some(lengths) = value_lengths {
                        whole = lengths[row as usize] as usize == term.as_ref().len();
                    }
                    out.write_doc(row, positions.len() as u32, positions);
                })?;
                out.close_term().ok()?;
                frequent.consider(field, term.as_ref(), docs, whole);
            }
            out.close().ok()?;
        }
        Some(())
    }
}

impl<'s> Column<'_, &'s [u8]> {
    fn tokenize(&mut self, value: &'s str, row: u32) -> Option<bool> {
        let mut position = 0;
        let mut push = |token| {
            if self.positional {
                self.record(token, row, position)?;
                position += 1;
            } else {
                self.push(token, row)?;
            }
            Some(())
        };
        // Preserve the exact SimpleTokenizer boundaries for Unicode. For
        // ASCII the equivalent byte classification works eight lanes at a time.
        if !value.is_ascii() {
            let mut whole = true;
            for token in value.split(|c: char| !c.is_alphanumeric()) {
                whole &= token.len() == value.len();
                if !token.is_empty() {
                    push(token.as_bytes())?;
                }
            }
            return Some(whole);
        }
        let bytes = value.as_bytes();
        let (words, tail) = bytes.as_chunks::<8>();
        let mut start = 0;
        let mut split_at = |end| {
            if start < end {
                push(&bytes[start..end])?;
            }
            start = end + 1;
            Some(())
        };
        for (idx, w) in words.iter().enumerate() {
            let mut separators = separator_mask(*w);
            while separators != 0 {
                split_at(idx * 8 + separators.trailing_zeros() as usize / 8)?;
                separators &= separators - 1;
            }
        }
        // Inspect at most seven more bytes. Re-splitting the unfinished
        // word would scan every byte twice for an alphanumeric ID.
        for (idx, byte) in tail.iter().enumerate() {
            if !byte.is_ascii_alphanumeric() {
                split_at(words.len() * 8 + idx)?;
            }
        }
        if start < bytes.len() {
            push(&bytes[start..])?;
        }
        Some(start == 0 && !bytes.is_empty())
    }
}

/// One high bit per non-alphanumeric ASCII byte. Adding 0x80 minus a
/// threshold sets the high bit in each lane at or above it. Both operands
/// are 7-bit, so there are no carries between lanes. Fold ASCII case only
/// for the boundary test, leaving the indexed bytes untouched.
fn separator_mask(word: [u8; 8]) -> u64 {
    const LANES: u64 = 0x0101_0101_0101_0101;
    let x = u64::from_le_bytes(word);
    let lower = x | (LANES * 0x20);
    let digits = (x + LANES * (0x80 - b'0' as u64)) ^ (x + LANES * (0x7f - b'9' as u64));
    let letters = (lower + LANES * (0x80 - b'a' as u64)) ^ (lower + LANES * (0x7f - b'z' as u64));
    !(digits | letters) & (LANES * 0x80)
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::sync::Arc;

    use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, UnboundedMemoryPool};
    use tantivy::{DocSet, SegmentReader, TERMINATED, Term};

    use super::*;

    fn reservation() -> MemoryReservation {
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
        MemoryConsumer::new("test").register(&pool)
    }

    #[test]
    fn merge_charges_new_scratch_and_bounds_the_combined_peak() {
        use datafusion::execution::memory_pool::GreedyMemoryPool;

        // Model a local server closing a large file. Exercise the reservations
        // without allocating the physical buffers for nine runs.
        let capacity = 7168 << 20;
        let limit = capacity / 8;
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(capacity));
        let retained = 240 << 20;
        let input = MemoryConsumer::new("compressed runs").register(&pool);
        input.try_grow(retained).unwrap();
        let scratch = input.new_empty();
        let reserve = |budget| reserve_merge(&scratch, 9, retained, retained, budget);
        reserve(limit).unwrap();
        let required = scratch.size();
        assert_eq!(pool.reserved(), required + retained);
        assert!(required <= limit && pool.reserved() > limit);
        assert!(pool.reserved() <= (capacity / 6).min(MAX_MERGE_BYTES));
        scratch.free();
        assert!(reserve(required - 1).is_none());
        // Even an unlimited pool must respect the combined ceiling.
        let large = MAX_MERGE_BYTES / 4;
        assert!(reserve_merge(&scratch, 64, large, large, usize::MAX).is_none());
        let busy = input.new_empty();
        busy.try_grow(capacity - retained - required + 1).unwrap();
        assert!(reserve(limit).is_none());
        assert_eq!(scratch.size(), 0);
        drop((input, busy));
        assert_eq!(pool.reserved(), 0);
    }

    #[test]
    fn only_one_tantivy_component_can_grow_at_once() {
        let scratch = reservation();
        let limit = 200 << 20;
        let retained = 65 << 20;
        // Six compressed runs with dictionary, positions and postings.
        // Counting all three old buffers rejects this otherwise viable merge.
        assert!(reserve_merge(&scratch, 6, retained, retained, limit).is_none());
        reserve_merge(&scratch, 6, retained, 28 << 20, limit).unwrap();
        assert_eq!(scratch.size(), 168 << 20);
        scratch.free();
        // Scratch fits on its own, but compressed inputs would put this
        // merge over the combined limit.
        assert!(reserve_merge(&scratch, 6, 80 << 20, 20 << 20, limit).is_none());
        assert_eq!(scratch.size(), 0);
    }

    fn rows(index: &Index, term: Term) -> Vec<u32> {
        let segments = index.searchable_segments().unwrap();
        assert_eq!(segments.len(), 1);
        let reader = SegmentReader::open(&segments[0]).unwrap();
        let field = index.schema().get_field("value").unwrap();
        let inverted = reader.inverted_index(field).unwrap();
        let mut out = Vec::new();
        if let Some(mut postings) = inverted
            .read_postings(&term, IndexRecordOption::Basic)
            .unwrap()
        {
            while postings.doc() != TERMINATED {
                out.push(postings.doc());
                postings.advance();
            }
        }
        out
    }

    #[test]
    fn raw_values_and_tokens_respect_nulls_and_physical_append_order() {
        let long = "a".repeat(128);
        let text = format!("Café-2.{long}");
        let field = Field::from_field_id(0);
        let term = |s: &str| Term::from_field_text(field, s);
        for kind in [Analyzer::String, Analyzer::Text] {
            let memory = reservation();
            let mut values = Values::new(kind);
            values
                .strings(
                    [None, Some(""), Some(text.as_str())].into_iter(),
                    &memory,
                    usize::MAX,
                )
                .unwrap();
            let mut next = Values::new(kind);
            next.strings(
                [Some("café"), None, Some("Café")].into_iter(),
                &memory.new_empty(),
                usize::MAX,
            )
            .unwrap();
            values.append(next, &memory, usize::MAX).unwrap();
            let (_, index) = values
                .segment(&RamDirectory::create(), 6, &memory.new_empty(), usize::MAX)
                .unwrap();
            assert_eq!(rows(&index, term("café")), [3]);
            if kind == Analyzer::Text {
                assert_eq!(rows(&index, term("Café")), [2, 5]);
                assert_eq!(rows(&index, term(&long)), [2]);
                assert!(rows(&index, term("")).is_empty());
            } else {
                assert_eq!(rows(&index, term("Café")), [5]);
                assert_eq!(rows(&index, term(&text)), [2]);
                assert_eq!(rows(&index, term("")), [1]);
            }
        }
    }

    #[test]
    fn signed_values_use_the_same_coordinates_and_reject_partial_files() {
        let docs = || Values::Numbers(vec![None, Some(i64::MIN), None, Some(i64::MAX)]);
        let dir = RamDirectory::create();
        assert!(
            docs()
                .segment(&dir, 3, &reservation(), usize::MAX)
                .is_none()
        );
        assert!(docs().segment(&dir, 4, &reservation(), 1024).is_none());
        let (_, index) = docs().segment(&dir, 4, &reservation(), usize::MAX).unwrap();
        let term = |n| Term::from_field_i64(Field::from_field_id(0), n);
        assert_eq!(rows(&index, term(i64::MIN)), [1]);
        assert_eq!(rows(&index, term(i64::MAX)), [3]);
    }

    #[test]
    fn reject_oversized_tokens_but_allow_long_multi_token_strings() {
        let long = "x".repeat(MAX_TOKEN_LEN + 1);
        let sentence = "x ".repeat(MAX_TOKEN_LEN);
        let accepts = |kind, value: &str| {
            Values::new(kind)
                .strings([Some(value)].into_iter(), &reservation(), usize::MAX)
                .is_some()
        };
        assert!(!accepts(Analyzer::String, &long));
        assert!(!accepts(Analyzer::Text, &long));
        assert!(!accepts(Analyzer::String, &sentence));
        assert!(accepts(Analyzer::Text, &sentence));
    }
    // Compare the actual files used by the range reader against the generic
    // Tantivy path. This covers token counts, dictionary order, duplicate
    // removal, signed encoding, skip data, and the partial final block.
    #[test]
    fn bulk_columns_match_tantivy_serialization() {
        let punctuation: String = (0..=127u8).map(char::from).collect();
        let literals = [
            None,
            Some(""),
            Some("a_a"),
            Some("café-١٢٣_ΣΣ"),
            Some("A a A a A"),
            Some("...💗."),
            Some("áb 猫😺猫"),
            Some(punctuation.as_str()),
        ];
        for kind in [Analyzer::Integer, Analyzer::String, Analyzer::Text] {
            let mut values = Values::new(kind);
            let dir = RamDirectory::create();
            let field = Field::from_field_id(0);
            let template = create_index(
                &dir,
                &[inverted::FieldInfo {
                    field: IndexedField { field_id: 1, kind },
                    whole_tokens: false,
                }],
                &[kind == Analyzer::Text],
            )
            .unwrap();
            let mut reference = Index::builder()
                .schema(template.schema())
                .tokenizers(template.tokenizers().clone())
                .single_segment_index_writer::<TantivyDocument>(RamDirectory::create(), 1 << 20)
                .unwrap();
            let strings: Vec<_> = (0..2049)
                .map(|row| {
                    if row < 300 {
                        Some("a a a")
                    } else {
                        literals[row % literals.len()]
                    }
                })
                .collect();
            for (row, text) in strings.iter().copied().enumerate() {
                let mut doc = TantivyDocument::default();
                if let Values::Numbers(numbers) = &mut values {
                    let n = text.map(|_| (row % 13) as i64 - 7);
                    numbers.push(n);
                    if let Some(value) = n {
                        doc.add_i64(field, value);
                    }
                } else if let Some(text) = text {
                    doc.add_text(field, text);
                }
                reference.add_document(doc).unwrap();
            }
            if kind != Analyzer::Integer {
                values
                    .strings(strings.iter().copied(), &reservation(), usize::MAX)
                    .unwrap();
            }
            let reference = reference.finalize().unwrap();
            let (_, bulk) = values
                .segment(
                    &RamDirectory::create(),
                    strings.len(),
                    &reservation(),
                    usize::MAX,
                )
                .unwrap();
            assert_same_segment(&reference, &bulk);
        }
    }

    fn assert_same_segment(reference: &Index, actual: &Index) {
        let a = reference.searchable_segments().unwrap();
        let b = actual.searchable_segments().unwrap();
        assert_eq!((a.len(), b.len()), (1, 1));
        assert_eq!(a[0].meta().max_doc(), b[0].meta().max_doc());
        for component in [
            SegmentComponent::Terms,
            SegmentComponent::Postings,
            SegmentComponent::Positions,
            SegmentComponent::FieldNorms,
            SegmentComponent::FastFields,
            SegmentComponent::Store,
        ] {
            let read = |s: &Segment| {
                s.open_read(component.clone())
                    .unwrap()
                    .read_bytes()
                    .unwrap()
            };
            assert_eq!(
                read(&a[0]).as_slice(),
                read(&b[0]).as_slice(),
                "{component:?}"
            );
        }
    }

    #[test]
    fn stacked_postings_match_tantivy_across_empty_and_uneven_runs() {
        let literals = [
            Some("café-١٢٣_ΣΣ"),
            Some("red red blue red"),
            None,
            Some(""),
            Some("áb 猫😺猫"),
            Some("..."),
        ];
        // The first run fixes whether the word field records positions.
        // An all-null run in the middle must still shift every subsequent ID.
        for positions in [true, false] {
            let mut runs = Vec::new();
            for (i, rows) in [127, 1, 257, 128, 2049, 3].into_iter().enumerate() {
                let memory = reservation();
                let texts = (0..rows).map(|row| match i {
                    0 if !positions => Some("red"),
                    2 => None,
                    _ => literals[(row + i) % literals.len()],
                });
                let mut columns = vec![];
                for (id, kind) in [(1, Analyzer::Text), (2, Analyzer::String)] {
                    let mut values = Values::new(kind);
                    values.strings(texts.clone(), &memory, usize::MAX).unwrap();
                    columns.push((id, values));
                }
                let ids = texts
                    .enumerate()
                    .map(|(row, value)| value.map(|_| (row % 17) as i64 - 8))
                    .collect();
                columns.push((3, Values::Numbers(ids)));
                runs.push(Run::build(columns, rows, memory, usize::MAX, runs.first()).unwrap());
            }
            let inputs = runs.iter().map(|run| run.index.clone()).collect::<Vec<_>>();
            let reference =
                tantivy::indexer::merge_indices(&inputs, RamDirectory::create()).unwrap();
            let actual =
                stack::merge(&runs, &RamDirectory::create(), &mut Default::default()).unwrap();
            assert_same_segment(&reference, &actual);
        }
    }

    #[test]
    fn stacking_requires_matching_schemas_and_exact_run_lengths() {
        let run = |s: &str| {
            let memory = reservation();
            let mut values = Values::new(Analyzer::Text);
            values
                .strings([Some(s)].into_iter(), &memory, usize::MAX)
                .unwrap();
            Run::build(vec![(1, values)], 1, memory, usize::MAX, None).unwrap()
        };
        let rejects = |runs: &[Run]| {
            stack::merge(runs, &RamDirectory::create(), &mut Default::default()).is_none()
        };
        assert!(rejects(&[run("one"), run("two words")]));
        let mut short = run("one");
        short.rows += 1;
        assert!(rejects(&[run("one"), short]));
    }

    #[test]
    fn empty_text_has_no_terms_and_preserves_row_positions() {
        let mut values = Values::new(Analyzer::Text);
        values
            .strings(
                [None, Some(""), Some("?!")].into_iter(),
                &reservation(),
                usize::MAX,
            )
            .unwrap();
        let (_, index) = values
            .segment(&RamDirectory::create(), 3, &reservation(), usize::MAX)
            .unwrap();
        let segment = &index.searchable_segments().unwrap()[0];
        let reader = SegmentReader::open(segment).unwrap();
        assert_eq!(reader.max_doc(), 3);
        assert_eq!(
            reader
                .inverted_index(Field::from_field_id(0))
                .unwrap()
                .terms()
                .num_terms(),
            0
        );
    }

    #[test]
    fn full_dictionary_accepts_an_existing_term_without_growth() {
        let work = reservation();
        let mut column = Column::new(&work, 0, usize::MAX);
        let first = 0usize.to_be_bytes();
        column.push(first, 0).unwrap();
        let capacity = column.terms.capacity();
        for i in 1..capacity {
            column.push(i.to_be_bytes(), 0).unwrap();
        }
        assert_eq!(column.terms.len(), capacity);
        column.budget = work.size();

        column.push(first, 0).unwrap();
        column.push(first, 1).unwrap();
        assert_eq!(column.terms.capacity(), capacity);
        assert_eq!(column.terms[&first].last, 1);
        assert_eq!(column.tokens, capacity as u64 + 2);
        assert_eq!(work.size(), column.budget);
        assert!(column.push(capacity.to_be_bytes(), 2).is_none());
        assert_eq!(column.terms.len(), capacity);
    }

    #[test]
    fn dictionary_over_budget_never_publishes_a_prefix() {
        let mut values = Values::new(Analyzer::Text);
        let input = (0..1024).map(|i| format!("k{i} ")).collect::<String>();
        values
            .strings(
                [Some(input.as_str())].into_iter(),
                &reservation(),
                usize::MAX,
            )
            .unwrap();
        let dir = RamDirectory::create();
        let work = reservation();
        let limit = (4 << 20) + 4096;
        assert!(values.segment(&dir, 1, &work, limit).is_none());
        assert!(work.size() <= limit);
        assert!(
            Index::open(dir)
                .unwrap()
                .searchable_segments()
                .unwrap()
                .is_empty()
        );
    }
    #[test]
    fn ascii_separators_agree_with_unicode_in_every_lane() {
        for i in 0..8 {
            for byte in 0..=127u8 {
                let mut word = [0, b'a', b'0', 127, b'_', b'Z', b'9', b'!'];
                word[i] = byte;
                let expected = word.iter().enumerate().fold(0u64, |bits, (position, &c)| {
                    bits | (u64::from(!char::from(c).is_alphanumeric()) << (8 * position + 7))
                });
                assert_eq!(separator_mask(word), expected);
            }
        }
    }

    #[test]
    fn whole_token_proof_covers_full_ascii_words_and_partial_tails() {
        let work = reservation();
        for len in 0..=41 {
            for sep in 0..=len {
                let mut bytes = vec![b'a'; len];
                if sep < len {
                    bytes[sep] = b'-';
                }
                let value = std::str::from_utf8(&bytes).unwrap();
                let mut column = Column::new(&work, 0, usize::MAX);
                let whole = column.tokenize(value, 0).unwrap();
                assert_eq!(whole, len > 0 && sep == len, "{value:?}");
                let expected = value
                    .split('-')
                    .filter(|s| !s.is_empty())
                    .collect::<Vec<_>>();
                assert_eq!(column.tokens, expected.len() as u64);
                for term in expected {
                    assert!(column.terms.contains_key(term.as_bytes()));
                }
            }
        }
    }

    #[test]
    fn deltas_preserve_order_deduplicate_and_cross_widths() {
        let work = reservation();
        let mut column = Column::new(&work, 0, usize::MAX);
        let mut expected = (3..2052).collect::<Vec<u32>>();
        let mut row = *expected.last().unwrap();
        for gap in [2, 1, 127, 128, 16_383, 16_384, 2_097_151, 2_097_152, 1] {
            row += gap;
            expected.push(row);
        }
        expected.push((1 << 24) - 1);
        for &row in &expected {
            column.push(*b"id", row).unwrap();
            column.push(*b"id", row).unwrap();
        }
        assert_eq!(column.tokens as usize, expected.len() * 2);
        let hits = column.terms.remove(b"id").unwrap();
        let mut actual = Vec::new();
        hits.emit(&mut column.gaps, &mut Vec::new(), |id, _| actual.push(id))
            .unwrap();
        assert_eq!(actual, expected);
    }
}
