//! File data sources for Parquet, CSV, JSON, Avro, text, binary and Arrow files: [`listing`] resolves
//! paths and globs to files, plans their scans and writes, and deletes files; [`formats`] holds
//! each format and [`options`] their read and write options.

pub mod error;
pub mod formats;
pub mod listing;
pub mod options;
mod url;
mod utils;

pub use url::{listing_url_exists, resolve_listing_urls, resolve_table_url};
