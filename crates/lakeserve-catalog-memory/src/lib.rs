//! [`MemoryCatalogProvider`]: a catalog that keeps its databases and the entries of its tables
//! and views in the server's memory, while the tables' data stays in their files.

mod managed_table;
mod provider;

pub use provider::MemoryCatalogProvider;
