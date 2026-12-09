//! Connections from one worker to the others.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use datafusion::common::Result;
use lakeserve_mesh::{Connection, Mux, Secret};
use tokio::runtime::Handle;

use crate::error::worker_lost;

/// A connection to a worker, behind a lock that its dialling holds.
type Dialled = Arc<tokio::sync::Mutex<Option<Mux>>>;

/// Connections to other workers, kept for later queries.
pub(crate) struct Peers {
    secret: Secret,
    /// The mesh runtime, which drives the connections.
    runtime: Handle,
    /// The connections kept to each worker.
    per_peer: usize,
    /// The connections by address and lane, each behind its own lock, so that only the users of
    /// a connection being dialled wait for it.
    connections: Mutex<HashMap<(String, usize), Dialled>>,
}

impl Peers {
    pub(crate) fn new(secret: Secret, runtime: Handle) -> Self {
        Self {
            secret,
            runtime,
            per_peer: 1,
            connections: Mutex::default(),
        }
    }

    /// Keeps `per_peer` connections to each worker.
    pub(crate) fn with_connections_per_peer(mut self, per_peer: usize) -> Self {
        self.per_peer = per_peer.max(1);
        self
    }

    /// The connection of `lane` to the worker at `address`, dialled if there is none: lanes
    /// share the peer's connections in turn.
    pub(crate) async fn connect(&self, address: &str, lane: usize) -> Result<Mux> {
        self.dial(address, lane % self.per_peer).await
    }

    /// The connection of `lane` to the worker at `address` for reads of the blocks it caches,
    /// apart from those that exchanges and runtime filters use: a block's few megabytes then never
    /// wait behind an exchange's data queued on the same connection (head-of-line blocking).
    pub(crate) async fn connect_for_blocks(&self, address: &str, lane: usize) -> Result<Mux> {
        self.dial(address, self.per_peer + lane % self.per_peer)
            .await
    }

    async fn dial(&self, address: &str, slot: usize) -> Result<Mux> {
        let peer = {
            let mut connections = self.connections.lock().unwrap_or_else(|e| e.into_inner());
            let key = (address.to_string(), slot);
            Arc::clone(connections.entry(key).or_default())
        };
        let mut peer = peer.lock().await;
        if let Some(mux) = peer.as_ref()
            && !mux.is_closed()
        {
            return Ok(mux.clone());
        }
        let connection = Connection::connect(address, &self.secret, &self.runtime)
            .await
            .map_err(|e| worker_lost(format!("cannot reach worker {address}: {e}")))?;
        // Only stream data and credits arrive on a connection this worker opened.
        let (mux, _) = Mux::new(connection);
        *peer = Some(mux.clone());
        Ok(mux)
    }
}
