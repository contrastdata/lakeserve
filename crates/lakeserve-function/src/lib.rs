//! Spark SQL functions as DataFusion UDFs: the [`scalar`], [`aggregate`] and [`window`] functions
//! that DataFusion lacks or defines differently, including the HLL, theta, tuple and KLL sketches
//! and the aggregates that compute Iceberg column statistics.

pub mod aggregate;
pub mod error;
mod frequent_items;
mod functions_nested_utils;
mod functions_utils;
mod hll_sketch;
pub mod infallible;
mod kll;
pub mod range_keys;
pub mod scalar;
mod schema_inference;
pub mod sketch {
    pub use crate::hll_sketch::DEFAULT_LG_CONFIG_K as DEFAULT_HLL_LG_CONFIG_K;
    pub use crate::theta_sketch::DEFAULT_LG_NOM_ENTRIES as DEFAULT_THETA_LG_NOM_ENTRIES;
    pub use crate::tuple_sketch::{Mode as TupleSummaryMode, SummaryKind as TupleSummaryKind};
}
mod theta_sketch;
mod tuple_sketch;
pub mod window;
