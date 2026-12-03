//! Code generators for build scripts: the option types of data sources from their YAML
//! definitions ([`data_source::options`]) and the Iceberg REST catalog client from its OpenAPI
//! specification ([`openapi::generator`]).

pub mod data_source;
pub mod error;
pub mod openapi;
