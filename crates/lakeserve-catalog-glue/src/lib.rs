//! Iceberg tables in the AWS Glue Data Catalog, as Apache Iceberg's `GlueCatalog` keeps them.

mod client;
mod factory;
mod provider;
mod state;
mod status;
mod table_input;

pub use client::{DefaultGlueCredentials, GlueClient, GlueClientOptions, GlueCredentials};
pub use factory::GlueCatalogFactory;
pub use provider::{GlueCatalogOptions, GlueCatalogProvider};

#[cfg(test)]
mod tests;
