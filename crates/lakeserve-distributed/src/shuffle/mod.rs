//! Exchanges between workers: a stage's output is hash-partitioned, and each partition is streamed
//! to the worker that owns it, which reads it from every worker that produces the exchange.
//!
//! Each pair of producer and partition has a mesh stream of its own, opened by the reader with a
//! `ShuffleRead` frame: DataFusion reads the partitions of a join or an aggregate independently and
//! at different times, so partitions sharing a stream would wait for one another.

#[cfg(test)]
mod bench;
mod buffer;
mod partition;
mod reader;
mod registry;
mod router;
#[cfg(test)]
mod tests;
mod writer;

use std::collections::HashMap;
use std::sync::Arc;

use lakeserve_mesh::proto::{RuntimeFilterBuild, ShuffleInput};
pub(crate) use partition::{hash_partition_ids, hash_rows};
pub(crate) use reader::{bind_inputs, exchange_read, reads_exchange};
#[cfg(test)]
pub(crate) use reader::{reading, reading_in};
pub(crate) use registry::ExchangeRegistry;
#[cfg(test)]
pub(crate) use writer::UNREAD;
pub(crate) use writer::{ShuffleWriter, Stop};

use crate::peers::Peers;
use crate::runtime_filter::RuntimeFilterRegistry;

/// An exchange of one attempt of a query.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct ExchangeKey {
    pub query: String,
    pub attempt: u32,
    pub exchange: u32,
}

/// What a worker needs to read the exchanges of one task and to send its runtime filters.
pub(crate) struct TaskInputs {
    pub query_id: String,
    pub attempt: u32,
    pub inputs: HashMap<u32, Arc<ShuffleInput>>,
    /// Worker ids to their mesh addresses.
    pub addresses: HashMap<String, String>,
    pub peers: Arc<Peers>,
    /// The runtime filters this worker builds from joins' build sides.
    pub filter_builds: Vec<RuntimeFilterBuild>,
    /// The filters of this worker's writers, which receive the filters built here for them.
    pub local_filters: Arc<RuntimeFilterRegistry>,
}
