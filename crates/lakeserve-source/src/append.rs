//! Tables that take rows as whole commits. A source that opens its tables as [`AppendTable`]s
//! gets `INSERT` with rows or a query, the server's buffer of small inserts and `/v1/ingest`.

use std::fmt::Debug;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion_common::Result;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// An existing table that a write has resolved.
#[async_trait]
pub trait AppendTable: Debug + Send + Sync {
    /// Commits `rows`, at least one unless [`commits_empty`](Self::commits_empty), and returns the ID of the commit that holds them. The rows
    /// have the table's columns, in order.
    ///
    /// The rows may come from many statements, all of which are answered with this result:
    /// - Commit all of the rows or none. Return
    ///   [`CommitStateUnknownError`](lakeserve_common_datafusion::error::CommitStateUnknownError)
    ///   if the outcome is unknown. After any other error, the rows may be sent again.
    /// - Return [`UnavailableError`](lakeserve_common_datafusion::error::UnavailableError) to
    ///   ask clients to retry, for example after losing to concurrent commits.
    /// - Check when committing that the table still has the ID and a compatible schema for the
    ///   [`TableSchemaVersion`](lakeserve_common_datafusion::catalog::TableSchemaVersion) the
    ///   write resolved. It may have been replaced since.
    /// - Advance `producers` in the same commit, as [`ProducerBatch`] describes.
    async fn append(
        &self,
        rows: SendableRecordBatchStream,
        producers: Vec<ProducerBatch>,
        ctx: Arc<TaskContext>,
    ) -> Result<i64>;

    /// Whether a write without rows has something to commit too, such as one that also deletes
    /// what its rows replace. Otherwise it does nothing.
    fn commits_empty(&self) -> bool {
        false
    }
}

/// The last batch that a producer committed to a table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProducerCheckpoint {
    pub sequence: u64,
    pub digest: String,
    pub rows: u64,
    pub snapshot_id: i64,
}

/// One producer's batch among the rows of a commit. Unless `sequence` is one more than the
/// producer's checkpoint, or zero for a new producer, the whole commit must fail with
/// [`UnavailableError`](lakeserve_common_datafusion::error::UnavailableError), adding no rows.
/// Otherwise the batch becomes the producer's checkpoint.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ProducerBatch {
    pub producer: Uuid,
    pub sequence: u64,
    pub digest: String,
    pub rows: u64,
}
