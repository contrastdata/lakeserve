//! The read-only `system` catalog: [`SystemCatalogProvider`] lists its tables, such as the
//! server's sessions and the results it keeps for reuse, and [`service::SystemTableService`] reads
//! their rows from the system store.

mod batch;
pub mod physical_plan;
pub mod planner;
pub mod predicate;
pub mod provider;
pub mod service;
pub mod table_source;

pub use provider::{SYSTEM_CATALOG_NAME, SystemCatalogProvider};
