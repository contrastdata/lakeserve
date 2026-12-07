//! The errors of ingest, and which of them a client may retry.

use std::fmt;
use std::time::Duration;

use thiserror::Error;

use crate::journal::JournalError;
use crate::sink::TableId;

pub type Result<T, E = IngestError> = std::result::Result<T, E>;

/// Which bound an append ran into.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BusyReason {
    /// The journal holds `max_journal_bytes` of frames that are not published yet.
    JournalFull,
    /// Appends that wait for the disk hold their share of `max_buffered_bytes`.
    MemoryFull,
    /// The oldest frame that is not published yet waited longer than `max_publish_lag`.
    Behind,
}

impl fmt::Display for BusyReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::JournalFull => {
                f.write_str("its journal is full of rows that wait for publication")
            }
            Self::MemoryFull => f.write_str("too many appends wait for the disk"),
            Self::Behind => f.write_str("its rows wait longer than they may for publication"),
        }
    }
}

#[derive(Debug, Error)]
pub enum IngestError {
    /// Nothing was journaled. The same append succeeds once publication or the disk catches up.
    #[error("ingest into {table} is busy: {reason}; retry in {} ms", retry_after.as_millis())]
    Busy {
        table: TableId,
        reason: BusyReason,
        retry_after: Duration,
    },
    /// The batch does not fit the table. Nothing was journaled.
    #[error("the rows do not fit the schema of {table}: {message}")]
    Schema { table: TableId, message: String },
    /// The request body could not be decoded. Nothing was journaled.
    #[error("invalid input: {0}")]
    InvalidInput(String),
    #[error("table {0} does not exist")]
    TableNotFound(TableId),
    #[error("an append of {bytes} bytes exceeds the limit of {limit} bytes: send it in parts")]
    TooLarge { bytes: u64, limit: u64 },
    /// The table's journal or its recovery failed. Whether the rows were journaled is not known
    /// when this answers an append: they were not acknowledged, and may still be published.
    #[error("ingest into {table} is unavailable: {message}")]
    Unavailable { table: TableId, message: String },
    #[error("ingest is shut down")]
    Closed,
    #[error("invalid ingest configuration: {0}")]
    Config(String),
    #[error(transparent)]
    Journal(#[from] JournalError),
    /// What an [`IngestSink`](crate::IngestSink) answers an append whose `after` is not the
    /// table's committed sequence. Nothing was committed, and the same append fails again: the
    /// publisher reads the committed sequence before it does anything else.
    #[error(
        "the committed sequence of {table} is {committed:?}, and the append expects {expected:?}"
    )]
    SequenceConflict {
        table: TableId,
        /// The `after` of the append.
        expected: Option<u64>,
        /// What the table holds.
        committed: Option<u64>,
    },
    /// Any other error of the engine behind [`IngestSink`](crate::IngestSink).
    #[error("{0}")]
    Sink(#[source] Box<dyn std::error::Error + Send + Sync>),
}

impl IngestError {
    /// Wraps an engine error for an [`IngestSink`](crate::IngestSink) to return.
    pub fn sink(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Self {
        Self::Sink(error.into())
    }

    /// Whether the same request can succeed later without a change by the client.
    pub fn is_retryable(&self) -> bool {
        matches!(
            self,
            Self::Busy { .. } | Self::Unavailable { .. } | Self::Sink(_)
        )
    }

    /// How long a client should wait before it retries, when the error says.
    pub fn retry_after(&self) -> Option<Duration> {
        match self {
            Self::Busy { retry_after, .. } => Some(*retry_after),
            _ => None,
        }
    }
}
