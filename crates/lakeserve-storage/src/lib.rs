//! Lakeserve's reads of remote object stores: a block cache on local disk, counters of the
//! requests that reach the stores, Parquet scans that prefetch through the cache, the caches of
//! file listings, footers and statistics that planning reads, and remote checkpoints.

#[cfg(test)]
#[global_allocator]
static GLOBAL: lakeserve_memory::TrackingAllocator<std::alloc::System> =
    lakeserve_memory::TrackingAllocator::new(std::alloc::System, &lakeserve_memory::SERVER);

mod block_cache;
mod counting;
mod decompressed_pages;
pub mod file_listing_cache;
pub mod file_metadata_cache;
pub mod file_statistics_cache;
mod parquet;
pub mod remote_checkpoint;
mod request_log;

use std::sync::Arc;

use lakeserve_object_store::ObjectStoreLayers;
use object_store::{ObjectStore, ObjectStoreScheme};
use url::Url;

pub use crate::block_cache::{
    AUTO_DISK_PATH, BlockCache, BlockCacheConfig, BlockCacheDiskConfig, BlockCachePrefetchConfig,
    CacheFill, DISK_SHARE, MIN_DISK_SIZE, cache_limit,
};
pub use crate::counting::{CountingObjectStore, ObjectStoreCounters};
pub use crate::decompressed_pages::{DecompressedPages, DecompressedPagesStats};
pub use crate::parquet::parquet_reader_factory;
pub use crate::request_log::{LoggedRequestsObjectStore, RequestLog};

/// The layers of a server's object stores: `counters` count the requests that S3 stores send,
/// `requests`, if any, logs their reads, and `cache` serves their reads. Other stores stay as
/// they are.
pub fn object_store_layers(
    cache: Arc<BlockCache>,
    counters: Arc<ObjectStoreCounters>,
    requests: Option<Arc<RequestLog>>,
) -> ObjectStoreLayers {
    ObjectStoreLayers {
        remote: Some(Arc::new(
            move |url: &Url, store: Arc<dyn ObjectStore>| -> Arc<dyn ObjectStore> {
                if !is_s3(url) {
                    return store;
                }
                let counted = Arc::new(CountingObjectStore::new(store, Arc::clone(&counters)));
                match &requests {
                    Some(log) => Arc::new(LoggedRequestsObjectStore::new(
                        counted,
                        Arc::clone(log),
                        url,
                    )),
                    None => counted,
                }
            },
        )),
        outer: Some(Arc::new(
            move |url: &Url, store: Arc<dyn ObjectStore>| -> Arc<dyn ObjectStore> {
                if !is_s3(url) {
                    return store;
                }
                cache.serve(store, url)
            },
        )),
        ..ObjectStoreLayers::default()
    }
}

fn is_s3(url: &Url) -> bool {
    matches!(
        ObjectStoreScheme::parse(url),
        Ok((ObjectStoreScheme::AmazonS3, _))
    )
}
