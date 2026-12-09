//! The decoded metadata a server keeps: Iceberg manifests and position deletes, Parquet footers
//! and, on a coordinator, the rows its queries observed of scans and joins; and the decompressed
//! Parquet pages it keeps. Each cache is bounded, holds memory only as it fills, and is counted
//! by the memory governor with the memory nothing else accounts for. The pages also give memory
//! back to queries that need it.

use std::sync::Arc;

use datafusion::execution::cache::Cache as _;
use lakeserve_common_datafusion::history::CardinalityHistory;
use lakeserve_iceberg::cache::IcebergMetadataCache;
use lakeserve_storage::DecompressedPages;
use lakeserve_storage::file_metadata_cache::MokaFileMetadataCache;

use crate::governor::ElasticMemory;

/// The server's caches of decoded metadata.
#[derive(Clone)]
pub(crate) struct DecodedMetadata {
    pub iceberg: Arc<IcebergMetadataCache>,
    pub footers: Arc<MokaFileMetadataCache>,
    pub history: Option<Arc<CardinalityHistory>>,
    pub pages: Option<Arc<DecompressedPages>>,
}

impl DecodedMetadata {
    /// What the caches of decoded metadata may still take before they evict. The pages take
    /// only what queries leave, and are left no room.
    pub(crate) fn room(&self) -> usize {
        let iceberg = &self.iceberg;
        [
            (
                iceberg.manifests_memory_limit(),
                iceberg.manifests_memory_used(),
            ),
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

    /// The memory the caches give back to queries that need it.
    pub(crate) fn elastic(&self) -> Option<Arc<dyn ElasticMemory>> {
        self.pages
            .as_ref()
            .map(|pages| Arc::new(Pages(Arc::clone(pages))) as Arc<dyn ElasticMemory>)
    }
}

/// The decompressed pages as memory the governor resizes.
struct Pages(Arc<DecompressedPages>);

impl ElasticMemory for Pages {
    fn held(&self) -> usize {
        self.0.memory_used().try_into().unwrap_or(usize::MAX)
    }

    fn capacity(&self) -> usize {
        self.0.allowed().try_into().unwrap_or(usize::MAX)
    }

    fn limit(&self) -> usize {
        self.0.limit().try_into().unwrap_or(usize::MAX)
    }

    fn resize(&self, capacity: usize) -> usize {
        self.0
            .resize(capacity as u64)
            .try_into()
            .unwrap_or(usize::MAX)
    }
}
