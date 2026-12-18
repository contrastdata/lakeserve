//! The `mesh` section of the server's configuration.

use serde::Deserialize;

/// How the nodes of a cluster exchange data.
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct MeshConfig {
    /// How this node compresses the Arrow batches it sends to other nodes.
    pub compression: MeshCompression,
    /// The connections a worker keeps to each other worker, over which it spreads the exchange
    /// streams it reads from that worker. Cloud networks cap the bandwidth of one connection
    /// (5 Gbit/s on AWS outside a cluster placement group), well below that of a large instance.
    pub connections_per_peer: usize,
    /// The threads that drive a node's connections, which do no query work.
    pub threads: usize,
}

impl Default for MeshConfig {
    fn default() -> Self {
        Self {
            compression: MeshCompression::default(),
            connections_per_peer: 8,
            threads: 8,
        }
    }
}

/// How batches sent to other nodes are compressed.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MeshCompression {
    #[default]
    None,
    Lz4,
    Zstd,
}
