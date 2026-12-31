//! The object stores of a session: [`DynamicObjectStoreRegistry`] creates the S3, local or
//! in-memory store of each URL on first use and wraps it in the server's [`ObjectStoreLayers`],
//! such as the block cache. [`scoped`] holds stores for reads with credentials of their own.

#[cfg(test)]
#[global_allocator]
static GLOBAL: lakeserve_memory::TrackingAllocator<std::alloc::System> =
    lakeserve_memory::TrackingAllocator::new(std::alloc::System, &lakeserve_memory::SERVER);

mod bucket_region;
pub mod cleanup;
mod layers;
mod lookup;
mod path;
mod registry;
mod s3;
pub mod scoped;

pub use layers::local::{read_ahead, waits_for_disk};
pub use path::{
    ResolvedObjectStorePath, delete_object_store_prefix_objects, resolve_object_store_path,
};
pub use registry::{DynamicObjectStoreRegistry, ObjectStoreLayer, ObjectStoreLayers};
pub use s3::AwsCredentials;

/// A per-request override in `GetOptions::extensions` for stores that cache
/// object ranges. On a single PUT, `Bypass` also opts out of staging and
/// writing the uploaded bytes through to the block cache.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CacheFill {
    /// Populate the block cache as usual.
    Fill,
    /// Use cached data but avoid populating the cache on a miss.
    Skip,
    /// Forward the original range unchanged. The caller already coalesces
    /// concurrent requests and caches these bytes at its own granularity.
    Bypass,
}
