//! What planning derives from a file's footer alone, kept beside the footer while it lives: a
//! scan of files whose footers are cached plans each file without walking its column chunks
//! again.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock, Mutex, OnceLock, PoisonError, Weak};

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::parquet::arrow::parquet_to_arrow_schema;
use datafusion::parquet::file::metadata::ParquetMetaData;

use super::row_group_bounds::{FileClusteredColumns, clustered_columns};
use super::{FileFieldIds, ParquetScanMetadata, footer_suffix, metadata_suffix, scan_metadata};

/// What a footer tells planning of its file, of a given size.
pub(super) struct FooterFacts {
    /// The bytes at the end of the file that hold its footer.
    pub footer_suffix: Option<u64>,
    /// The bytes at the end of the file that hold its footer and page index.
    pub metadata_suffix: Option<u64>,
    pub field_ids: FileFieldIds,
    /// The file's row groups, for a scan that reads its columns by name.
    pub scan_metadata: Option<ParquetScanMetadata>,
    /// The columns whose bounds tell the file's row groups apart.
    pub clustered: Option<FileClusteredColumns>,
    /// The Arrow schema the file is read as, derived when first asked for.
    schema: OnceLock<Option<SchemaRef>>,
}

/// The schema that the file with metadata `footer`, of `size` bytes, is read as, derived once
/// while the footer is cached: for a file of many columns that takes longer than what planning
/// looks up in it.
pub fn file_schema(footer: &Arc<ParquetMetaData>, size: u64) -> Option<SchemaRef> {
    footer_facts(footer, size)
        .schema
        .get_or_init(|| derive_schema(footer))
        .clone()
}

fn derive_schema(footer: &ParquetMetaData) -> Option<SchemaRef> {
    let file = footer.file_metadata();
    parquet_to_arrow_schema(file.schema_descr(), file.key_value_metadata())
        .ok()
        .map(Arc::new)
}

/// The file schema read from this footer, sharing the conversion with planning
/// where it already keeps the footer's facts. Do not derive all those facts
/// just to read the schema. File size affects the suffixes, never the schema.
pub fn schema_of_footer(footer: &Arc<ParquetMetaData>) -> Option<SchemaRef> {
    match known_facts(footer, None) {
        Some(facts) => facts.schema.get_or_init(|| derive_schema(footer)).clone(),
        None => derive_schema(footer),
    }
}

/// The facts of a footer, with a weak reference to it: the entry of a footer is found only while
/// the footer lives, and the weak reference keeps its address from being reused until then.
struct Entry {
    footer: Weak<ParquetMetaData>,
    size: u64,
    facts: Arc<FooterFacts>,
}

/// How many footers' facts the server keeps before it forgets those of footers no longer cached.
const KEPT: usize = 1 << 16;

static FACTS: LazyLock<Mutex<HashMap<usize, Entry>>> = LazyLock::new(Default::default);

/// The weak reference keeps the allocation at this address unique while
/// the entry exists. Only the suffixes depend on the file size.
fn known_facts(footer: &Arc<ParquetMetaData>, size: Option<u64>) -> Option<Arc<FooterFacts>> {
    let kept = FACTS.lock().unwrap_or_else(PoisonError::into_inner);
    let entry = kept.get(&(Arc::as_ptr(footer) as usize))?;
    if size.is_some_and(|size| size != entry.size)
        || !Weak::ptr_eq(&entry.footer, &Arc::downgrade(footer))
    {
        return None;
    }
    Some(Arc::clone(&entry.facts))
}

/// The facts of `footer`, the footer of a file of `size` bytes, derived once while it lives.
pub(super) fn footer_facts(footer: &Arc<ParquetMetaData>, size: u64) -> Arc<FooterFacts> {
    let key = Arc::as_ptr(footer) as usize;
    if let Some(facts) = known_facts(footer, Some(size)) {
        return facts;
    }
    let facts = Arc::new(FooterFacts {
        footer_suffix: footer_suffix(footer, size),
        metadata_suffix: metadata_suffix(footer, size),
        field_ids: FileFieldIds::of(footer),
        scan_metadata: scan_metadata(footer, None),
        clustered: clustered_columns(footer),
        schema: OnceLock::new(),
    });
    let mut kept = FACTS.lock().unwrap_or_else(PoisonError::into_inner);
    if kept.len() >= KEPT {
        kept.retain(|_, entry| entry.footer.strong_count() > 0);
        if kept.len() >= KEPT {
            kept.clear();
        }
    }
    kept.insert(
        key,
        Entry {
            footer: Arc::downgrade(footer),
            size,
            facts: Arc::clone(&facts),
        },
    );
    facts
}
