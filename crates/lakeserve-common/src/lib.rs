//! Types and utilities that every Lakeserve crate shares, below DataFusion: the server
//! [`config`], the [`spec`] plans that Spark Connect requests and SQL become before resolution, the
//! [`actor`] framework, Tokio runtimes and telemetry helpers.

pub mod actor;
pub mod config;
pub mod error;
pub mod error_condition;
pub mod geoarrow;
pub mod gold_data;
pub mod runtime;
pub mod spec;
pub mod stack;
pub mod storage_credentials;
pub mod telemetry;
pub mod unsupported;
pub mod utils;

/// The version of Lakeserve, which every crate of the workspace shares.
pub const LAKESERVE_VERSION: &str = env!("CARGO_PKG_VERSION");
