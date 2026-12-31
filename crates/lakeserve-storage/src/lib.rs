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
mod part_reads;
pub mod remote_checkpoint;

use std::sync::Arc;
use std::time::Duration;

use lakeserve_object_store::{DynamicObjectStoreRegistry, ObjectStoreLayers};
use object_store::{ObjectStore, ObjectStoreScheme};
use url::Url;

pub use crate::block_cache::{
    AUTO_DISK_PATH, BlockCache, BlockCacheConfig, BlockCacheDiskConfig, BlockCacheObjectStore,
    BlockCachePrefetchConfig, CacheFill, DISK_SHARE, MIN_DISK_SIZE, PeerAnswer, PeerDeclined,
    PeerNotHeld, PeerPermit, PeerRead, PeerReadError, PeerReadStats, PeerReads, PeerReply,
    PeerStatus, cache_limit,
};
pub use crate::counting::{CountingObjectStore, ObjectStoreCounters};
pub use crate::decompressed_pages::{
    DecodedBatches, DecodedBatchesStats, DecompressedPages, DecompressedPagesStats,
};
pub use crate::parquet::parquet_reader_factory;

/// The layers of a server's object stores: `counters` count the requests that S3 stores send,
/// and `cache` serves their reads. Other stores stay as they are.
pub fn object_store_layers(
    cache: Arc<BlockCache>,
    counters: Arc<ObjectStoreCounters>,
    share_default_stores: bool,
) -> ObjectStoreLayers {
    // Registries are per session. Keep the default S3 clients and the caches
    // keyed by their identity shared within this server, including between
    // short-lived sessions. Explicit registrations (including scoped credentials)
    // bypass these layers. Each server creates its own layers on its I/O runtime.
    let clients = share_default_stores.then(|| {
        moka::sync::Cache::builder()
            .name("lakeserve-default-s3-clients")
            .max_capacity(256)
            .time_to_idle(Duration::from_secs(300))
            .build()
    });
    ObjectStoreLayers {
        local: share_default_stores.then(DynamicObjectStoreRegistry::local_store),
        remote: Some(Arc::new(
            move |url: &Url, store: Arc<dyn ObjectStore>| -> Arc<dyn ObjectStore> {
                if !is_s3(url) {
                    return store;
                }
                Arc::new(CountingObjectStore::new(store, Arc::clone(&counters)))
            },
        )),
        outer: Some(Arc::new(
            move |url: &Url, store: Arc<dyn ObjectStore>| -> Arc<dyn ObjectStore> {
                if !is_s3(url) {
                    return store;
                }
                // Only these schemes unambiguously identify a bucket by authority.
                // HTTPS endpoints can use the same host for many path-style buckets.
                if let Some(clients) = &clients
                    && matches!(url.scheme(), "s3" | "s3a")
                    && url.username().is_empty()
                    && url.password().is_none()
                    && url.query().is_none()
                    && url.fragment().is_none()
                {
                    let key = (url.scheme().to_owned(), url.authority().to_owned());
                    return clients.get_with(key, || cache.serve(store, url));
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

#[cfg(test)]
mod tests {
    use std::error::Error;

    use datafusion::execution::object_store::ObjectStoreRegistry;
    use lakeserve_common::runtime::RuntimeHandle;
    use object_store::memory::InMemory;
    use tokio::runtime::Handle;

    use super::*;

    #[tokio::test]
    async fn default_s3_clients_are_shared_only_within_one_server() -> Result<(), Box<dyn Error>> {
        let server = |share| -> std::io::Result<_> {
            let cache = BlockCache::try_new(&BlockCacheConfig::default(), None, Handle::current())?;
            Ok(object_store_layers(Arc::new(cache), Arc::default(), share))
        };
        let session = |layers| {
            let runtime = RuntimeHandle::new(Handle::current(), Handle::current());
            DynamicObjectStoreRegistry::new(runtime, layers)
        };
        let unshared = server(false)?;
        let layers = server(true)?;
        for name in ["file:///", "s3://orders/a"] {
            let url = Url::parse(name)?;
            let same_store = |stores: &ObjectStoreLayers| -> Result<_, Box<dyn Error>> {
                Ok(Arc::ptr_eq(
                    &session(stores.clone()).get_store(&url)?,
                    &session(stores.clone()).get_store(&url)?,
                ))
            };
            assert!(!same_store(&unshared)?);
            assert!(same_store(&layers)?);
        }
        let first = session(layers.clone());
        let second = session(layers.clone());
        let other = session(server(true)?);
        let url = Url::parse("s3://orders/a")?;
        let default = first.get_store(&url)?;
        assert!(Arc::ptr_eq(
            &default,
            &second.get_store(&Url::parse("s3://orders/b")?)?
        ));
        assert!(!Arc::ptr_eq(&default, &other.get_store(&url)?));
        assert!(!Arc::ptr_eq(
            &default,
            &second.get_store(&Url::parse("s3://items/a")?)?
        ));

        let custom: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let previous = first.register_store(&url, Arc::clone(&custom));
        assert!(previous.is_some_and(|store| Arc::ptr_eq(&store, &default)));
        assert!(Arc::ptr_eq(&custom, &first.get_store(&url)?));
        assert!(Arc::ptr_eq(&default, &second.get_store(&url)?));
        drop(first);
        drop(second);
        let third = session(layers.clone());
        assert!(Arc::ptr_eq(&default, &third.get_store(&url)?));

        let a = Url::parse("https://s3.amazonaws.com/orders/a")?;
        let b = Url::parse("https://s3.amazonaws.com/items/b")?;
        assert!(!Arc::ptr_eq(
            &third.get_store(&a)?,
            &session(layers).get_store(&b)?
        ));
        Ok(())
    }
}
