//! The traits that a data source implements: [`datasource::DataSource`] for file formats and
//! table formats, which reads and writes tables, and [`lakesource::LakeSource`] for table formats
//! such as Iceberg, which adds the [`lakerelation`] and [`lakeprocedure`] providers of a table's
//! metadata tables and procedures.

pub mod append;
pub mod datasource;
pub mod lakeprocedure;
pub mod lakerelation;
pub mod lakesource;
pub mod otlp;
pub mod partition;
