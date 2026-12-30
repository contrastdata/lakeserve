//! Coalesce concurrent reads of immutable index directories, ranges and
//! physical selections. Never cache errors, SQL results or live-row masks.

use std::hash::{Hash, Hasher};
use std::sync::{Arc, Weak};

use bytes::Bytes;
use datafusion::execution::object_store::ObjectStoreUrl;
use lakeserve_object_store::CacheFill;
use moka::future::Cache;
use object_store::path::Path;
use object_store::{GetOptions, GetRange, GetResult, ObjectStore};
use parquet::arrow::arrow_reader::{RowSelection, RowSelector};
use tantivy::InvertedIndexReader;
use tantivy::directory::{FileSlice, OwnedBytes};
use tantivy::postings::TermInfo;

use super::IndexedField;

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub(super) enum Block {
    Directory,
    Range(u32, std::ops::Range<usize>),
    Postings(u32, i32, std::ops::Range<usize>, u32),
    // Nonempty posting lists have distinct offsets within a field.
    // Keep the full sequence, including order and repeated words.
    Phrase(u32, i32, Box<[usize]>),
    // A union of the same lists has different semantics from a phrase.
    Union(u32, i32, Box<[usize]>),
    Pattern {
        crc: u32,
        field: i32,
        regex: bool,
        expression: Box<[u8]>,
    },
}

/// A registry can replace the store for a URL. A weak reference pins just
/// the allocation identity, without keeping the store or its credentials alive.
#[derive(Clone, Debug)]
struct StoreId(Weak<dyn ObjectStore>);

impl PartialEq for StoreId {
    fn eq(&self, other: &Self) -> bool {
        self.0.ptr_eq(&other.0)
    }
}

impl Eq for StoreId {}

impl Hash for StoreId {
    fn hash<H: Hasher>(&self, state: &mut H) {
        // Weak::ptr_eq ignores the vtable too.
        self.0.as_ptr().cast::<()>().hash(state);
    }
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub(crate) struct Key {
    store: StoreId,
    url: ObjectStoreUrl,
    path: Path,
    identity: u64,
    // Include the directory checksum so we cannot mix generations.
    pub(super) block: Block,
}

impl Key {
    pub(super) fn new(
        store: &Arc<dyn ObjectStore>,
        url: &ObjectStoreUrl,
        path: &Path,
        identity: u64,
        block: Block,
    ) -> Self {
        Self {
            store: StoreId(Arc::downgrade(store)),
            url: url.clone(),
            path: path.clone(),
            identity,
            block,
        }
    }

    // Moka already shares these immutable, checksummed ranges between
    // concurrent readers. A second cache would round even the smallest
    // dictionary and posting requests up to one or more whole slices.
    pub(super) async fn get(&self, range: GetRange) -> Result<GetResult, ()> {
        let store = self.store.0.upgrade().ok_or(())?;
        let mut options = GetOptions::new().with_range(Some(range));
        options.extensions.insert(CacheFill::Bypass);
        store.get_opts(&self.path, options).await.map_err(|_| ())
    }

    pub(super) async fn read(&self, range: std::ops::Range<usize>) -> Result<Bytes, ()> {
        let wanted = range.start as u64..range.end as u64;
        let result = self.get(GetRange::Bounded(wanted.clone())).await?;
        if result.range != wanted {
            return Err(());
        }
        let bytes = result.bytes().await.map_err(|_| ())?;
        (bytes.len() == range.len()).then_some(bytes).ok_or(())
    }
}

pub(crate) struct FieldReader {
    pub(super) field: IndexedField,
    pub(super) whole_tokens: bool,
    pub(super) reader: Arc<InvertedIndexReader>,
    pub(super) postings: FileSlice,
    pub(super) positions: FileSlice,
    pub(super) frequent: super::inverted::Dictionary,
    /// The letter pairs of a large dictionary, in the cold part of the file.
    pub(super) pairs: Option<FileSlice>,
}

#[derive(Clone)]
pub(crate) enum Page {
    Range(OwnedBytes),
    Postings(Arc<RowSelection>),
    Expansion(Arc<[TermInfo]>, usize),
    // The expansion exceeded a fixed limit. Always evaluate in SQL.
    PatternBypass,
    Directory {
        fields: Arc<[Arc<FieldReader>]>,
        size: usize,
        directory_bytes: usize,
        tail_bytes: usize,
        crc: u32,
        parquet_suffix: Option<std::num::NonZeroU32>,
    },
}

// Directory handles have only a weak reference back to this cache.
pub(crate) type IndexCache = Arc<Cache<Key, Page>>;

pub(crate) fn index_cache(capacity: u64) -> IndexCache {
    Cache::builder()
        .name("iceberg-text-index")
        .max_capacity(capacity)
        .weigher(|key: &Key, page: &Page| {
            let key_bytes = size_of::<Key>()
                + key.url.as_str().len()
                + key.path.as_ref().len()
                + match &key.block {
                    Block::Phrase(_, _, words) | Block::Union(_, _, words) => {
                        size_of_val(words.as_ref())
                    }
                    Block::Pattern { expression, .. } => expression.len(),
                    _ => 0,
                };
            let bytes = match page {
                Page::Range(bytes) => bytes.len(),
                Page::PatternBypass => 0,
                Page::Expansion(terms, _) => 2 * size_of::<usize>() + size_of_val(terms.as_ref()),
                Page::Postings(rows) => {
                    // A packed selection's iter() would also allocate all of
                    // its runs. Account for the buffer and fixed overhead,
                    // or allow for spare capacity in a run vector.
                    128 + match rows.as_mask() {
                        Some(mask) => mask.inner().capacity(),
                        None => 2 * rows.iter().count().max(4) * size_of::<RowSelector>(),
                    }
                }
                // File handles, the SSTable FST and its block addresses all
                // reference one allocation. Allow 4 KiB for the reader,
                // handles and other fixed costs, plus Remote's copy of Key.
                Page::Directory {
                    tail_bytes, fields, ..
                } => {
                    tail_bytes
                        + 4096 * fields.len()
                        + key_bytes
                        + fields.iter().map(|f| f.frequent.size()).sum::<usize>()
                }
            };
            u32::try_from(key_bytes + size_of::<Page>() + bytes).unwrap_or(u32::MAX)
        })
        .build()
        .into()
}
