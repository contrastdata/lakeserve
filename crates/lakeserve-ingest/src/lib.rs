//! Async insert: the rows of many statements that append to one table, committed together.
//!
//! A [`Buffer`] keeps the rows of each table, by the table's UUID, and commits them through one
//! narrow trait, [`Append`], which writes rows into a table and commits them as one snapshot.
//! It knows nothing of plans, sessions or catalogs: the statements' rows arrive cast and fitted
//! to their table, and their commit is whatever [`Append`] does.
//!
//! A table publishes one snapshot at a time. After idle it commits the first group immediately.
//! Small groups usually observe [the server interval](BufferOptions::interval).
//! By default [adaptive batching](BufferOptions::adaptive) can shorten this wait
//! for repeated bursts and publish two full writer jobs together when concurrent
//! producers have already supplied enough input. Each statement stays whole.
//! All statements in one publication receive its snapshot ID or its error.
//!
//! A table may instead set a [batch policy](BatchPolicy) that waits from the arrival of its
//! oldest pending statement, and set its own size, statement count and memory thresholds.
//! A policy change, like a schema change, starts a new group in the same queue.
//!
//! Buffered rows are held against [`BufferOptions::max_size`], one bound over all tables, and
//! reserved from the server's memory through [`Reserve`]: a statement whose rows do not fit is
//! refused at once with a delay after which to retry, as is a statement into a table whose
//! [`Pressure`] says it has fallen too far behind. A buffer never assumes it is the only one for
//! its table: it keeps nothing in the table, and commits as any writer does.
//!
//! [`Buffer::close`] stops taking rows, commits what is buffered, answers, and returns once
//! every table has.

mod buffer;
mod policy;
#[cfg(test)]
mod tests;

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use arrow::array::RecordBatch;
use async_trait::async_trait;
pub use buffer::{Buffer, BufferStats, FittedRows, Input};
pub use lakeserve_maintenance::InsertPressure;
pub use lakeserve_memory::Work;
pub use policy::BatchPolicy;
use uuid::Uuid;

/// A table that rows are buffered for: its UUID, which tells it from a table of the same name
/// created after it was dropped, and its name, fully qualified, by which it is committed to.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TableKey {
    pub uuid: Uuid,
    pub schema_id: i32,
    pub name: Vec<String>,
}

impl fmt::Display for TableKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} ({})", self.name.join("."), self.uuid)
    }
}

/// Writer output with no reference to the original rows. The files belong to
/// this value until publication. Dropping it before submission abandons them.
pub struct Staged<T> {
    pub files: T,
    /// Number of data files in the unpublished snapshot.
    pub count: usize,
    /// Memory retained by their descriptors and statistics.
    pub bytes: usize,
    /// Encoded data file bytes in the snapshot, including Parquet footers.
    pub data_bytes: u64,
    /// The latest job's file size target, if its layout allows growth.
    pub unfilled_file_target: Option<u64>,
}

/// Writes rows into a table and commits them.
#[async_trait]
pub trait Append: Send + Sync + 'static {
    type Error: std::error::Error + Send + Sync + 'static;

    type Files: Send;
    /// Progress belonging to one statement. The publisher advances all
    /// checkpoints atomically with the snapshot or fails the entire group.
    type Checkpoint: Send + Sync;

    /// Admit work for this buffer. A writer may publish immediately on its
    /// own permit. The buffer drops the permit before waiting for more input.
    async fn admit(&self) -> Result<Box<dyn Send + Sync>, Self::Error> {
        Ok(Box::new(()))
    }

    /// Add a writer job to one unpublished snapshot. Release all input rows
    /// before returning so that the next writer can use their memory.
    async fn write(
        &self,
        table: &TableKey,
        work: &Arc<Work>,
        batches: Vec<RecordBatch>,
        previous: Option<Self::Files>,
    ) -> Result<Staged<Self::Files>, Self::Error>;

    /// Publish all writer jobs together. No caller is acknowledged before this succeeds.
    async fn publish(
        &self,
        table: &TableKey,
        work: &Arc<Work>,
        files: Self::Files,
        checkpoints: Vec<Self::Checkpoint>,
    ) -> Result<i64, Self::Error>;

    /// Writes `batches` into `table` and commits them as one snapshot, whose id it returns.
    /// Advance the same checkpoints as [`Self::publish`] in that commit.
    /// The work runs as queries of `work`, the table's, so that it is ranked by what the
    /// table's inserts did before. It fails as if the table were not found if the table no
    /// longer has its UUID.
    async fn append(
        &self,
        table: &TableKey,
        work: &Arc<Work>,
        batches: Vec<RecordBatch>,
        checkpoints: Vec<Self::Checkpoint>,
    ) -> Result<i64, Self::Error>;
}

/// How hard inserts into a table push back, as the table's backlog of small files says: asked
/// without waiting as a statement's rows arrive, and again, reading the table as it is, before
/// each commit to it.
#[async_trait]
pub trait Pressure: Send + Sync + 'static {
    /// The pressure as last known, without reading anything, or `None` on a cache miss.
    fn current(&self, table: &TableKey) -> Option<InsertPressure>;

    /// The pressure as the table is now.
    async fn refresh(&self, table: &TableKey) -> InsertPressure;
}

/// Pressure that never pushes back.
#[derive(Debug, Default, Clone, Copy)]
pub struct NoPressure;

#[async_trait]
impl Pressure for NoPressure {
    fn current(&self, _table: &TableKey) -> Option<InsertPressure> {
        Some(InsertPressure::None)
    }

    async fn refresh(&self, _table: &TableKey) -> InsertPressure {
        InsertPressure::None
    }
}

/// Memory that buffered rows are held in, such as the server's memory pool.
pub trait Reserve: Send + Sync + 'static {
    /// Reserves `bytes` more; false if they cannot be had now.
    fn try_grow(&self, bytes: usize) -> bool;
    /// Gives back `bytes` reserved before.
    fn shrink(&self, bytes: usize);
}

/// Memory bounded only by [`BufferOptions::max_size`].
#[derive(Debug, Default, Clone, Copy)]
pub struct Unreserved;

impl Reserve for Unreserved {
    fn try_grow(&self, _bytes: usize) -> bool {
        true
    }

    fn shrink(&self, _bytes: usize) {}
}

/// How a buffer commits.
#[derive(Debug, Clone, Copy)]
pub struct BufferOptions {
    /// Adapt batching on tables without explicit flush triggers. Enabled by default.
    pub adaptive: bool,
    /// Spacing of small groups and upper bound on automatic collection of full jobs.
    pub interval: Duration,
    /// The bytes of rows waiting for a table at which its next writer starts without waiting for
    /// the interval.
    pub commit_size: usize,
    /// The most bytes of input, rows and prepared files across all tables.
    /// While converting an input the smaller representation also needs pool space.
    pub max_size: usize,
    /// How long a table with no rows keeps its place, and the identity its work is ranked by.
    pub idle: Duration,
    /// How long a client refused for want of room is told to wait.
    pub retry_after: Duration,
}

impl Default for BufferOptions {
    fn default() -> Self {
        Self {
            adaptive: true,
            interval: Duration::from_millis(500),
            commit_size: 64 << 20,
            max_size: 256 << 20,
            idle: Duration::from_secs(60),
            retry_after: Duration::from_secs(1),
        }
    }
}

/// What a statement's rows were committed in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Committed {
    pub snapshot_id: i64,
}

/// Why a statement's rows were not committed.
#[derive(Debug)]
pub enum InsertError<E> {
    /// The commit that held the rows failed: every statement in it fails with the same error.
    Commit(Arc<E>),
    /// The writer exited without reporting whether it published this group.
    CommitStateUnknown,
    /// The table's task exited while these rows were still waiting to be written.
    WriterStopped,
    /// The buffer is full, or the table's backlog is: the client may retry after the delay.
    Busy { retry_after: Duration, reason: Busy },
    /// The buffer is closed, as the server stops.
    Closed,
}

/// Why a statement was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Busy {
    /// The rows buffered over all tables, or the server's memory, have no room for the rows.
    Memory,
    /// The table already holds its share of the buffer.
    TableMemory,
    /// The table has more small files than its maintenance keeps up with.
    Backlog,
}

impl<E: fmt::Display> fmt::Display for InsertError<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Commit(e) => e.fmt(f),
            Self::CommitStateUnknown => f.write_str(
                "the insert writer exited during publication. Check the table state before retrying",
            ),
            Self::WriterStopped => f.write_str("the insert writer stopped before taking these rows"),
            Self::Busy {
                reason: Busy::Memory,
                ..
            } => f.write_str(
                "the server buffers as many inserted rows as it may hold: retry the insert later",
            ),
            Self::Busy {
                reason: Busy::TableMemory,
                ..
            } => f.write_str("the table's insert buffer is full: retry the insert later"),
            Self::Busy {
                reason: Busy::Backlog,
                ..
            } => f.write_str(
                "the table has more small files than its maintenance has merged: retry the \
                 insert later",
            ),
            Self::Closed => f.write_str("the server is stopping and takes no more inserts"),
        }
    }
}

impl<E: std::error::Error + 'static> std::error::Error for InsertError<E> {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Commit(e) => Some(e.as_ref()),
            _ => None,
        }
    }
}
