//! What planning derives from a file's footer alone, kept beside the footer while it lives: a
//! scan of files whose footers are cached plans each file without walking its column chunks
//! again.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock, Mutex, PoisonError, Weak};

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

/// The facts of `footer`, the footer of a file of `size` bytes, derived once while it lives.
pub(super) fn footer_facts(footer: &Arc<ParquetMetaData>, size: u64) -> Arc<FooterFacts> {
    let key = Arc::as_ptr(footer) as usize;
    {
        let kept = FACTS.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(entry) = kept.get(&key)
            && entry.size == size
            && Weak::ptr_eq(&entry.footer, &Arc::downgrade(footer))
        {
            return Arc::clone(&entry.facts);
        }
    }
    let facts = Arc::new(FooterFacts {
        footer_suffix: footer_suffix(footer, size),
        metadata_suffix: metadata_suffix(footer, size),
        field_ids: FileFieldIds::of(footer),
        scan_metadata: scan_metadata(footer, None),
        clustered: clustered_columns(footer),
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
