//! Optional physical access paths for immutable Iceberg files. The snapshot alone
//! determines which data and delete files are visible. A marker in a generated
//! filename is an invitation to probe, never evidence of coverage.
//!
//! This boundary binds one physical file to its index. Both the writer and the
//! reader operate on row positions within that file, independent of any snapshot,
//! manifest ordering, partition layout, or logical primary key.

mod codec;
pub(crate) use codec::MAX_ROWS;
pub(crate) mod coverage;
pub(crate) mod inverted;
mod reader;
pub(crate) mod receipt;
mod tantivy_writer;
mod writer;

use std::collections::HashMap;

use datafusion_common::{Result, plan_err};
pub(crate) use lakeserve_source::lakesource::{
    EQUALITY_INDEX_COLUMN as COLUMN, INVERTED_INDEX_COLUMN as INVERTED_COLUMN,
    TEXT_INDEX_COLUMN as TEXT_COLUMN, TEXT_INDEX_PREFIX as INDEX_PREFIX,
    is_text_index_property as index_property,
};
use object_store::path::Path;
pub(crate) use reader::{IndexCache, index_cache};
pub(crate) use receipt::TextIndex;
pub(crate) use writer::{FileBuilder, GroupBuilder, IndexWriter};

use crate::spec::{PrimitiveType, Schema, Type};

const MAX_FIELDS: usize = 16;

/// The compressed runs and merged postings must fit together at file close.
/// Use the same target for new files and for compaction.
pub(crate) const INDEXED_TARGET_FILE_SIZE: u64 = 128 << 20;

pub(crate) fn configured_columns(
    properties: &HashMap<String, String>,
) -> impl Iterator<Item = (&str, &str)> {
    properties.iter().filter_map(|(key, value)| {
        (index_property(key) && !value.is_empty()).then_some((key.as_str(), value.as_str()))
    })
}

/// Term encoding inside the one inverted index. The raw string encoding
/// preserves whole-value semantics on existing, pre-DDL tables.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum Analyzer {
    String,
    Integer,
    Text,
}

impl Analyzer {
    pub(crate) fn for_type(key: &str, field_type: &Type) -> Option<Self> {
        match field_type {
            Type::Primitive(PrimitiveType::String) => Some(match key {
                COLUMN | INVERTED_COLUMN => Self::String,
                _ => Self::Text,
            }),
            Type::Primitive(PrimitiveType::Int | PrimitiveType::Long)
                if !matches!(key, COLUMN | TEXT_COLUMN) =>
            {
                Some(Self::Integer)
            }
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct IndexedField {
    pub(crate) field_id: i32,
    pub(crate) kind: Analyzer,
}

#[derive(Debug, Clone, Hash)]
pub(crate) struct IndexConfig {
    pub(crate) fields: Vec<IndexedField>,
}

impl IndexConfig {
    pub(crate) fn resolve(
        properties: &HashMap<String, String>,
        schema: &Schema,
    ) -> Result<Option<Self>> {
        let mut fields = vec![];
        for (key, name) in configured_columns(properties) {
            if key == INDEX_PREFIX {
                return plan_err!("Index name cannot be empty");
            }
            let Some(field) = schema.fields().iter().find(|f| f.name == name) else {
                return plan_err!("{key} must name a top-level column, got '{name}'");
            };
            let Some(kind) = Analyzer::for_type(key, &field.field_type) else {
                return plan_err!(
                    "Unsupported index column '{name}' of type {}",
                    field.field_type
                );
            };
            if fields.iter().any(|f: &IndexedField| f.field_id == field.id) {
                return plan_err!("Column '{name}' is already indexed");
            }
            if fields.len() >= MAX_FIELDS {
                return plan_err!("At most {MAX_FIELDS} indexed columns are supported per table");
            }
            fields.push(IndexedField {
                field_id: field.id,
                kind,
            });
        }
        fields.sort_unstable_by_key(|f| f.field_id);
        Ok((!fields.is_empty()).then_some(Self { fields }))
    }

    #[cfg(test)]
    pub(crate) fn single(field_id: i32, kind: Analyzer) -> Self {
        Self {
            fields: vec![IndexedField { field_id, kind }],
        }
    }

    // Single-field files keep the original marker. A multi-field segment
    // identifies the exact set of field IDs inside its checked directory.
    pub(crate) fn marker(&self) -> String {
        match self.fields.as_slice() {
            [field] => format!("ls-iv-{}", field.field_id),
            _ => "ls-iv".into(),
        }
    }
}

#[derive(PartialEq)]
enum Marker {
    Legacy,
    Single(i32),
    Multiple,
}

/// Recognize only names allocated by DefaultLocationGenerator. This gates
/// lookup and derived-path deletion, including on tables with foreign files.
fn marked_field(name: &str) -> Option<Marker> {
    let (stem, suffix) = name.strip_suffix(".parquet")?.rsplit_once('.')?;
    let (uuid, seq) = stem.strip_prefix("part-")?.rsplit_once('-')?;
    if seq.len() != 20 || !seq.bytes().all(|c| c.is_ascii_digit()) || uuid.len() != 36 {
        return None;
    }
    seq.parse::<u64>().ok()?;
    let parsed = uuid::Uuid::try_parse(uuid).ok()?;
    if parsed.get_version_num() != 4
        || parsed.get_variant() != uuid::Variant::RFC4122
        || uuid.bytes().any(|c| c.is_ascii_uppercase())
    {
        return None;
    }
    if suffix == "ls-iv" {
        return Some(Marker::Multiple);
    }
    let (marker, field) = suffix.rsplit_once('-')?;
    if field.starts_with(['+', '0']) {
        return None;
    }
    let id = field.parse::<i32>().ok().filter(|id| *id > 0)?;
    match marker {
        "ls-eq" => Some(Marker::Legacy),
        "ls-iv" => Some(Marker::Single(id)),
        _ => None,
    }
}

#[cfg(test)]
pub(crate) fn indexed_field(path: &Path) -> Option<i32> {
    match marked_field(path.filename()?)? {
        Marker::Single(field) => Some(field),
        _ => None,
    }
}

pub(crate) fn matches_index(path: &Path, field_id: i32) -> bool {
    match path.filename().and_then(marked_field) {
        Some(Marker::Single(id)) => id == field_id,
        Some(Marker::Multiple) => true,
        _ => false,
    }
}

pub(crate) fn sidecar_location(location: &str) -> Option<String> {
    marked_field(location.rsplit('/').next()?)?;
    Some(format!("{}.puffin", location.strip_suffix(".parquet")?))
}

pub(crate) fn sidecar_path(path: &Path) -> Option<Path> {
    Path::parse(sidecar_location(path.as_ref())?).ok()
}

#[cfg(test)]
pub(crate) use tests::{
    index_without_positions as test_index_without_positions, inverted_index as test_inverted_index,
};
#[cfg(test)]
mod tests;
