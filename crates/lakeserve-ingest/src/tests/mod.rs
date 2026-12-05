#![expect(clippy::unwrap_used)]

//! Tests of the service against the fake sink, on the simulated file system (with the clock
//! paused, so that a test's schedule is the same on every run) and on local files.

mod backpressure;
mod crash;
mod group_commit;
mod schema_change;
mod service;
mod simulation;

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use crate::testing::{FakeSink, SimFs, TestGate, World, table_id, test_schema};
use crate::{Ingest, IngestConfig, IngestSink, PublishGate, TableId, TableStatus};

/// Small limits, so that a few rows fill a segment, a publication and the journal.
pub(crate) fn test_config(dir: impl Into<PathBuf>) -> IngestConfig {
    let mut config = IngestConfig::new(dir);
    config.segment_bytes = 2 << 10;
    config.max_append_bytes = 16 << 10;
    config.max_group_bytes = 64 << 10;
    config.publish_rows = 1000;
    config.publish_bytes = 32 << 10;
    config.max_publish_bytes = 64 << 10;
    config.min_commit_interval = Duration::from_millis(10);
    config.max_journal_bytes = 1 << 20;
    config.max_buffered_bytes = 256 << 10;
    config
}

/// A service's surroundings in memory: the process, its disk, the engine and the gate.
pub(crate) struct Env {
    pub(crate) world: Arc<World>,
    pub(crate) fs: SimFs,
    pub(crate) sink: Arc<FakeSink>,
    pub(crate) gate: Arc<TestGate>,
    pub(crate) config: IngestConfig,
}

impl Env {
    pub(crate) fn new(seed: u64) -> Self {
        let world = World::new();
        Self {
            fs: SimFs::new(Arc::clone(&world), seed),
            sink: FakeSink::new(Arc::clone(&world)),
            gate: TestGate::new(),
            config: test_config("/data/ingest"),
            world,
        }
    }

    pub(crate) async fn try_start(&self) -> crate::Result<Ingest> {
        Ingest::start_on(
            self.config.clone(),
            Arc::clone(&self.sink) as Arc<dyn IngestSink>,
            Arc::clone(&self.gate) as Arc<dyn PublishGate>,
            Arc::new(self.fs.clone()),
        )
        .await
    }

    pub(crate) async fn start(&self) -> Ingest {
        self.try_start().await.unwrap()
    }

    /// Creates a table of the test schema in the engine.
    pub(crate) fn table(&self, name: &str) -> TableId {
        let table = table_id(name);
        self.sink.create_table(&table, test_schema());
        table
    }

    /// Kills the service where it is, with or without the loss of what was not synced, and
    /// starts it again.
    pub(crate) async fn crash_and_restart(&self, ingest: Ingest, power_loss: bool) -> Ingest {
        ingest.crash().await;
        drop(ingest);
        if power_loss {
            self.fs.power_loss();
        } else {
            self.fs.kill();
        }
        self.fs.clear_failures();
        self.sink.clear_failures();
        self.world.revive();
        self.start().await
    }
}

pub(crate) fn status_of(ingest: &Ingest, table: &TableId) -> TableStatus {
    ingest
        .status()
        .into_iter()
        .find(|status| &status.table == table)
        .unwrap()
}

/// Lets every task run until all of them wait, without moving the clock.
pub(crate) async fn settle() {
    for _ in 0..50 {
        tokio::task::yield_now().await;
    }
}
