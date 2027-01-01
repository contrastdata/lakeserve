//! Definitions that Lakeserve crates share on top of DataFusion: catalog types and statuses,
//! session extensions and the [`session::job::JobRunner`] that runs plans, Parquet scan planning,
//! cardinality history and type coercion. The traits of data sources are in `lakeserve-source`.

pub mod array;
pub mod catalog;
pub mod column_change;
pub mod column_features;
pub mod column_metadata;
pub mod command;
pub mod display;
pub mod error;
pub mod extension;
pub mod fingerprint;
pub mod formatter;
pub mod history;
pub mod input_file;
mod java_float;
pub mod literal;
pub mod logical_expr;
pub mod logical_rewriter;
pub mod metadata_aggregate;
pub mod nesting;
pub mod observation;
pub mod options;
pub mod rename;
pub mod scan;
pub mod schema;
pub mod schema_evolution;
pub mod session;
pub mod statistics;
pub mod type_coercion;
pub mod type_metadata;
pub mod type_name;
pub mod unresolved_column;
pub mod utils;
pub mod uuid;
pub mod variant;

pub const OPTIMIZER_CORRELATION_KEY_PREFIX: &str = "__lakeserve_correlation_key";
