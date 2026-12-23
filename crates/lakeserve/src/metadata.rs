//! Each node caches Iceberg metadata, position deletes, Parquet footers and decompressed
//! pages. Coordinators also keep text index pages and row counts observed on scans and joins.
//! The memory governor tracks actual use as these bounded caches fill. The decompressed
//! pages and the decoded batches of local files can give memory back to queries that need it.

use std::sync::Arc;

use datafusion::execution::cache::Cache as _;
use lakeserve_common_datafusion::history::CardinalityHistory;
use lakeserve_iceberg::cache::IcebergMetadataCache;
use lakeserve_storage::file_metadata_cache::MokaFileMetadataCache;
use lakeserve_storage::{DecodedBatches, DecompressedPages};

use crate::governor::ElasticMemory;

/// The server's caches of decoded metadata.
#[derive(Clone)]
pub(crate) struct DecodedMetadata {
    pub iceberg: Arc<IcebergMetadataCache>,
    pub footers: Arc<MokaFileMetadataCache>,
    pub history: Option<Arc<CardinalityHistory>>,
    pub pages: Option<Arc<DecompressedPages>>,
    /// The decoded batches of local files, which `pages` hands to their readers.
    pub batches: Option<Arc<DecodedBatches>>,
}

impl DecodedMetadata {
    /// What the caches of decoded metadata may still take before they evict. The pages and
    /// batches take only what queries leave, and are left no room.
    pub(crate) fn room(&self) -> usize {
        let iceberg = &self.iceberg;
        [
            (
                iceberg.manifests_memory_limit(),
                iceberg.manifests_memory_used(),
            ),
            iceberg.text_index_memory(),
            (
                iceberg.position_deletes_memory_limit(),
                iceberg.position_deletes_memory_used(),
            ),
            (
                iceberg.table_metadata_memory_limit(),
                iceberg.table_metadata_memory_used(),
            ),
            (
                self.footers.cache_limit() as u64,
                self.footers.memory_used() as u64,
            ),
            self.history.as_ref().map_or((0, 0), |history| {
                (history.memory_limit() as u64, history.memory_used() as u64)
            }),
        ]
        .into_iter()
        .map(|(limit, used)| limit.saturating_sub(used))
        .fold(0u64, u64::saturating_add)
        .try_into()
        .unwrap_or(usize::MAX)
    }

    /// The memory the caches give back to queries that need it, first what costs least to make
    /// again.
    pub(crate) fn elastic(&self) -> Vec<Arc<dyn ElasticMemory>> {
        let pages = self
            .pages
            .clone()
            .map(|pages| Arc::new(Pages(pages)) as Arc<dyn ElasticMemory>);
        let batches = self
            .batches
            .clone()
            .map(|batches| Arc::new(Batches(batches)) as Arc<dyn ElasticMemory>);
        pages.into_iter().chain(batches).collect()
    }
}

fn bytes(bytes: u64) -> usize {
    bytes.try_into().unwrap_or(usize::MAX)
}

/// The decompressed pages as memory the governor resizes.
struct Pages(Arc<DecompressedPages>);

impl ElasticMemory for Pages {
    fn held(&self) -> usize {
        bytes(self.0.memory_used())
    }

    fn capacity(&self) -> usize {
        bytes(self.0.allowed())
    }

    fn limit(&self) -> usize {
        bytes(self.0.limit())
    }

    fn resize(&self, capacity: usize) -> usize {
        bytes(self.0.resize(capacity as u64))
    }
}

/// The decoded batches, likewise.
struct Batches(Arc<DecodedBatches>);

impl ElasticMemory for Batches {
    fn held(&self) -> usize {
        bytes(self.0.memory_used())
    }

    fn capacity(&self) -> usize {
        bytes(self.0.allowed())
    }

    fn limit(&self) -> usize {
        bytes(self.0.limit())
    }

    fn resize(&self, capacity: usize) -> usize {
        bytes(self.0.resize(capacity as u64))
    }
}
