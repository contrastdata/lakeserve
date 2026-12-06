//! Buffered ingest for Lakeserve: a durable journal per table, and a publisher per table that
//! commits the journaled rows as appends, each exactly once.
//!
//! The crate knows no engine. The glue gives it an [`IngestSink`] that commits to tables and a
//! [`PublishGate`] that reports maintenance pressure, and calls [`Ingest`].

mod codec;
mod config;
mod error;
mod fs;
mod journal;
mod metrics;
mod schema;
mod service;
mod sink;
mod table;
#[cfg(test)]
mod testing;
#[cfg(test)]
mod tests;

pub use codec::{decode_ipc_stream, decode_ndjson};
pub use config::{IngestConfig, SyncMode};
pub use error::{BusyReason, IngestError, Result};
pub use journal::{HEADER_LEN, JournalError};
pub use metrics::MetricsSnapshot;
pub use service::Ingest;
pub use sink::{IngestSink, OpenGate, Pressure, PublishGate, TableId};
pub use table::{Receipt, TableState, TableStatus};
