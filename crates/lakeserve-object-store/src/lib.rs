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

pub use path::{
    ResolvedObjectStorePath, delete_object_store_prefix_objects, resolve_object_store_path,
};
pub use registry::{DynamicObjectStoreRegistry, ObjectStoreLayer, ObjectStoreLayers};
pub use s3::AwsCredentials;
