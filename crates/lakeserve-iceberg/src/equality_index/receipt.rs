//! A receipt for a completed upload, carried with its data file through manifest rewrites.
//! No Iceberg schema extension, and no per-file metadata object. Older writers can drop the
//! optional Avro header. In that case only the original, filename-based discovery remains.

use std::collections::HashMap;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use serde::{Deserialize, Serialize};
use twox_hash::XxHash64;
use uuid::Uuid;

use super::inverted::FieldInfo;
use super::{IndexedField, MAX_FIELDS};
use crate::io::StoreContext;
use crate::spec::{DataFile, ManifestEntryRef};

pub(crate) const HEADER: &str = "lakeserve.text-index.v1";

/// A zero size records a failed build. A missing receipt on a marked file is unknown.
/// A later materialization gets a fresh immutable location, never a replacement PUT.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TextIndex {
    pub(crate) bytes: u32,
    // Exact suffix length for verification. Queries can also avoid a second GET
    // when the directory alone exceeds the reader's initial tail read.
    pub(crate) directory_bytes: u32,
    fields: Vec<(i32, [u8; 4])>,
    pub(crate) generation: Option<Uuid>,
}

fn tag(field: IndexedField) -> (i32, [u8; 4]) {
    // Whether tokens fill their values is a per-file proof, not part of the analyzer.
    (
        field.field_id,
        FieldInfo {
            field,
            whole_tokens: false,
        }
        .tag(),
    )
}

/// Extra lookup information, only for files that need more than the original marker.
#[derive(Clone, Debug)]
pub(crate) struct Attachment {
    pub(crate) receipt: TextIndex,
    pub(crate) path: Option<object_store::path::Path>,
}

impl TextIndex {
    pub(crate) fn attach(self, store: &StoreContext) -> Attachment {
        let path = self
            .generation
            .and_then(|id| store.resolve_to_absolute_path(&Self::location(id)).ok());
        Attachment {
            receipt: self,
            path,
        }
    }

    pub(crate) fn has_id(&self, id: i32) -> bool {
        self.bytes != 0 && self.fields.iter().any(|(field, _)| *field == id)
    }

    pub(crate) fn for_payload(
        fields: &[IndexedField],
        bytes: &[u8],
        generation: Option<Uuid>,
    ) -> Option<Self> {
        let directory = super::inverted::directory_size(bytes)?;
        Some(Self::new(fields, bytes.len(), directory, generation))
    }

    pub(crate) fn new(
        fields: &[IndexedField],
        bytes: usize,
        directory: usize,
        generation: Option<Uuid>,
    ) -> Self {
        Self {
            bytes: bytes as u32,
            directory_bytes: directory as u32,
            fields: fields.iter().copied().map(tag).collect(),
            generation,
        }
    }

    pub(crate) fn covers(&self, field: IndexedField) -> bool {
        self.bytes != 0 && self.fields.contains(&tag(field))
    }

    pub(crate) fn marker(&self) -> i32 {
        match self.fields.as_slice() {
            [(id, _)] => *id,
            _ => 0,
        }
    }

    pub(crate) fn location(id: Uuid) -> String {
        format!("metadata/ls-index-{id}.puffin")
    }

    pub(crate) fn memory(&self) -> usize {
        size_of::<Self>() + self.fields.len() * size_of::<(i32, [u8; 4])>()
    }
}

impl DataFile {
    /// A single-field sibling is discoverable by name. Keep its receipt
    /// when the exact directory size saves a second range request at open.
    pub(crate) fn index_for_scan(&self) -> Option<&TextIndex> {
        self.text_index.as_deref().filter(|index| {
            index.generation.is_some()
                || index.bytes == 0
                || index.fields.len() > 1
                || index.directory_bytes as usize
                    > super::inverted::initial_read(index.marker(), self.file_size_in_bytes)
        })
    }

    pub(crate) fn index_location(&self) -> Option<String> {
        match self.text_index.as_deref().and_then(|r| r.generation) {
            Some(id) => Some(TextIndex::location(id)),
            None => super::sidecar_location(&self.file_path),
        }
    }
}

// Bind to the manifest's *raw* path and immutable dimensions, independently of entry order.
// Readers still check the companion against the resolved object path and actual directory.
pub(crate) fn key(file: &DataFile) -> u64 {
    let path = XxHash64::oneshot(file.file_size_in_bytes, file.file_path.as_bytes());
    XxHash64::oneshot(path, &file.record_count.to_le_bytes())
}

// Little endian, per entry: file key, size, directory size, field count (high bit = generation),
// optional 16-byte UUID, then pairs of field ID and versioned analyzer tag. One CRC per header.
pub(crate) fn encode(entries: &[ManifestEntryRef]) -> Option<Vec<u8>> {
    let mut bytes = vec![];
    for entry in entries {
        let file = &entry.data_file;
        let Some(index) = &file.text_index else {
            continue;
        };
        bytes.extend_from_slice(&key(file).to_le_bytes());
        bytes.extend_from_slice(&index.bytes.to_le_bytes());
        bytes.extend_from_slice(&index.directory_bytes.to_le_bytes());
        bytes.push(index.fields.len() as u8 | (u8::from(index.generation.is_some()) << 7));
        if let Some(id) = index.generation {
            bytes.extend_from_slice(id.as_bytes());
        }
        for (id, kind) in &index.fields {
            bytes.extend_from_slice(&id.to_le_bytes());
            bytes.extend_from_slice(kind);
        }
    }
    if bytes.is_empty() {
        return None;
    }
    bytes.extend_from_slice(&crc32fast::hash(&bytes).to_le_bytes());
    // Avro allows arbitrary bytes, but common Iceberg readers (including fastavro)
    // decode *all* user metadata as UTF-8, even keys they do not understand.
    Some(STANDARD.encode(bytes).into_bytes())
}

pub(crate) fn decode(bytes: &[u8]) -> Option<HashMap<u64, TextIndex>> {
    fn take<const N: usize>(input: &mut &[u8]) -> Option<[u8; N]> {
        let (value, rest) = input.split_first_chunk()?;
        *input = rest;
        Some(*value)
    }
    let bytes = STANDARD.decode(bytes).ok()?;
    let (mut input, crc) = bytes.split_last_chunk()?;
    if crc32fast::hash(input) != u32::from_le_bytes(*crc) {
        return None;
    }
    let mut receipts = HashMap::new();
    while !input.is_empty() {
        let key = u64::from_le_bytes(take(&mut input)?);
        let bytes = u32::from_le_bytes(take(&mut input)?);
        let directory_bytes = u32::from_le_bytes(take(&mut input)?);
        if (bytes == 0) != (directory_bytes == 0) || directory_bytes > bytes {
            return None;
        }
        let [flags] = take(&mut input)?;
        let count = (flags & 0x7f) as usize;
        if !(1..=MAX_FIELDS).contains(&count) {
            return None;
        }
        let generation = if flags & 0x80 != 0 {
            Some(Uuid::from_bytes(take(&mut input)?))
        } else {
            None
        };
        let mut fields = Vec::with_capacity(count);
        let mut previous = 0;
        for _ in 0..count {
            let id = i32::from_le_bytes(take(&mut input)?);
            if id <= previous {
                return None;
            }
            fields.push((id, take(&mut input)?));
            previous = id;
        }
        receipts.insert(
            key,
            TextIndex {
                bytes,
                directory_bytes,
                fields,
                generation,
            },
        );
    }
    Some(receipts)
}
