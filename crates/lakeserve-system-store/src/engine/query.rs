//! Typed system store queries.

use std::ops::Bound;

use tokio::sync::mpsc;

use super::candidate::{CandidateSet, ValueOrd, candidate_key_bound, candidate_set};
use crate::access::StoreReader;
use crate::catalog::{OptionRow, SessionRow};
use crate::model::{OptionPrimaryKey, OptionTable, SessionPrimaryKey, SessionTable};
use crate::predicate::ValueFilter;
use crate::{SystemStoreError, SystemStoreResult};

/// Receives query rows without coupling the query implementation to its delivery mechanism.
pub(crate) trait RowCollector<T> {
    /// Returns `false` when the consumer has gone away and scanning should stop.
    fn push(&mut self, row: T) -> SystemStoreResult<bool>;
}

struct VecCollector<T> {
    rows: Vec<T>,
}

impl<T> Default for VecCollector<T> {
    fn default() -> Self {
        Self { rows: Vec::new() }
    }
}

impl<T> VecCollector<T> {
    fn into_rows(self) -> Vec<T> {
        self.rows
    }
}

impl<T> RowCollector<T> for VecCollector<T> {
    fn push(&mut self, row: T) -> SystemStoreResult<bool> {
        self.rows.push(row);
        Ok(true)
    }
}

struct ChannelCollector<T> {
    sender: mpsc::Sender<SystemStoreResult<Option<Vec<T>>>>,
    rows: Vec<T>,
    batch_size: usize,
}

impl<T> ChannelCollector<T> {
    fn new(sender: mpsc::Sender<SystemStoreResult<Option<Vec<T>>>>, batch_size: usize) -> Self {
        let batch_size = batch_size.max(1);
        Self {
            sender,
            rows: Vec::with_capacity(batch_size),
            batch_size,
        }
    }

    fn flush(&mut self) -> bool {
        if self.rows.is_empty() {
            return true;
        }
        let rows = std::mem::replace(&mut self.rows, Vec::with_capacity(self.batch_size));
        self.sender.blocking_send(Ok(Some(rows))).is_ok()
    }

    fn finish(&mut self) {
        if self.flush() {
            let _ = self.sender.blocking_send(Ok(None));
        }
    }

    fn fail(&self, error: SystemStoreError) {
        let _ = self.sender.blocking_send(Err(error));
    }
}

impl<T> RowCollector<T> for ChannelCollector<T> {
    fn push(&mut self, row: T) -> SystemStoreResult<bool> {
        self.rows.push(row);
        Ok(self.rows.len() < self.batch_size || self.flush())
    }
}

/// Materializes the query while borrowing the direct backend, then forwards row batches.
pub(crate) struct Eager;

/// Sends row batches as they are scanned from a transactional snapshot.
pub(crate) struct Deferred;

pub(crate) trait QueryDelivery {
    type Output;

    fn deliver<T>(
        self,
        sender: mpsc::Sender<SystemStoreResult<Option<Vec<T>>>>,
        batch_size: usize,
        execute: impl FnOnce(&mut dyn RowCollector<T>) -> SystemStoreResult<()>,
    ) -> Self::Output
    where
        T: Send + 'static;
}

impl QueryDelivery for Eager {
    type Output = Box<dyn FnOnce() + Send>;

    fn deliver<T>(
        self,
        sender: mpsc::Sender<SystemStoreResult<Option<Vec<T>>>>,
        batch_size: usize,
        execute: impl FnOnce(&mut dyn RowCollector<T>) -> SystemStoreResult<()>,
    ) -> Self::Output
    where
        T: Send + 'static,
    {
        let mut collector = VecCollector::default();
        let result = execute(&mut collector).map(|()| collector.into_rows());
        Box::new(move || send_rows(sender, result, batch_size))
    }
}

impl QueryDelivery for Deferred {
    type Output = ();

    fn deliver<T>(
        self,
        sender: mpsc::Sender<SystemStoreResult<Option<Vec<T>>>>,
        batch_size: usize,
        execute: impl FnOnce(&mut dyn RowCollector<T>) -> SystemStoreResult<()>,
    ) where
        T: Send + 'static,
    {
        let mut collector = ChannelCollector::new(sender, batch_size);
        match execute(&mut collector) {
            Ok(()) => {
                collector.finish();
            }
            Err(error) => collector.fail(error),
        }
    }
}

candidate_key_bound! {
    OptionPrimaryKey => OptionPrimaryKeyBound {
        key: String,
    }
}

candidate_key_bound! {
    SessionPrimaryKey => SessionPrimaryKeyBound {
        session_id: String,
    }
}

/// A strongly typed system store read request.
///
/// Each variant owns a row-batch channel. `Ok(Some(rows))` delivers rows, `Ok(None)` marks
/// successful completion, and `Err(error)` fails the query. Closing the channel without one of
/// those terminal messages means the read was cancelled before it could report its result.
pub(crate) enum SystemStoreQuery {
    Options {
        key: ValueFilter<String>,
        fetch: usize,
        batch_size: usize,
        sender: mpsc::Sender<SystemStoreResult<Option<Vec<OptionRow>>>>,
    },
    Sessions {
        session_id: ValueFilter<String>,
        fetch: usize,
        batch_size: usize,
        sender: mpsc::Sender<SystemStoreResult<Option<Vec<SessionRow>>>>,
    },
}

impl SystemStoreQuery {
    pub(crate) fn fail(self, error: SystemStoreError) {
        match self {
            Self::Options { sender, .. } => {
                let _ = sender.blocking_send(Err(error));
            }
            Self::Sessions { sender, .. } => {
                let _ = sender.blocking_send(Err(error));
            }
        }
    }

    pub(crate) fn execute<R, D>(self, reader: &R, delivery: D) -> D::Output
    where
        R: StoreReader,
        D: QueryDelivery,
    {
        match self {
            Self::Options {
                key,
                fetch,
                batch_size,
                sender,
            } => delivery.deliver(sender, batch_size, |collector| {
                query_options(reader, key, fetch, collector)
            }),
            Self::Sessions {
                session_id,
                fetch,
                batch_size,
                sender,
            } => delivery.deliver(sender, batch_size, |collector| {
                query_sessions(reader, session_id, fetch, collector)
            }),
        }
    }
}

fn send_rows<T>(
    sender: mpsc::Sender<SystemStoreResult<Option<Vec<T>>>>,
    result: SystemStoreResult<Vec<T>>,
    batch_size: usize,
) where
    T: Send + 'static,
{
    let batch_size = batch_size.max(1);
    match result {
        Ok(rows) => {
            let mut rows = rows.into_iter();
            loop {
                let batch = rows.by_ref().take(batch_size).collect::<Vec<_>>();
                if batch.is_empty() {
                    let _ = sender.blocking_send(Ok(None));
                    break;
                }
                if sender.blocking_send(Ok(Some(batch))).is_err() {
                    break;
                }
            }
        }
        Err(error) => {
            let _ = sender.blocking_send(Err(error));
        }
    }
}

fn scan_candidates<K, B, V, E, C>(
    candidates: CandidateSet<K, B>,
    fetch: usize,
    mut get: impl FnMut(&K) -> Result<Option<V>, E>,
    mut scan: impl FnMut(Bound<K>, Bound<K>, &mut dyn FnMut(K, V) -> bool) -> Result<(), E>,
    predicate: impl Fn(&V) -> SystemStoreResult<bool>,
    collector: &mut C,
) -> SystemStoreResult<()>
where
    K: Ord,
    B: ValueOrd<K>,
    E: Into<SystemStoreError>,
    C: RowCollector<V> + ?Sized,
{
    if fetch == 0 {
        return Ok(());
    }
    let mut count = 0;
    let mut add_if_matching = |row: V| -> SystemStoreResult<bool> {
        if predicate(&row)? {
            count += 1;
            if !collector.push(row)? || count == fetch {
                return Ok(true);
            }
        }
        Ok(false)
    };
    match candidates {
        CandidateSet::Points(points) => {
            for point in points {
                if let Some(row) = get(&point).map_err(Into::into)?
                    && add_if_matching(row)?
                {
                    break;
                }
            }
        }
        CandidateSet::Ranges(ranges) => {
            'ranges: for candidate in ranges {
                let mut predicate_error = None;
                let mut reached_fetch = false;
                scan(
                    Bound::Included(candidate.start),
                    Bound::Unbounded,
                    &mut |key, row| {
                        if candidate
                            .end
                            .as_ref()
                            .is_some_and(|end| end.cmp(&key).is_le())
                        {
                            return false;
                        }
                        match add_if_matching(row) {
                            Ok(done) => {
                                reached_fetch = done;
                                !done
                            }
                            Err(error) => {
                                predicate_error = Some(error);
                                false
                            }
                        }
                    },
                )
                .map_err(|error| -> SystemStoreError { error.into() })?;
                if let Some(error) = predicate_error {
                    return Err(error);
                }
                if reached_fetch {
                    break 'ranges;
                }
            }
        }
    }
    Ok(())
}

fn query_options<R, C>(
    reader: &R,
    key: ValueFilter<String>,
    fetch: usize,
    collector: &mut C,
) -> SystemStoreResult<()>
where
    R: StoreReader,
    C: RowCollector<OptionRow> + ?Sized,
{
    let candidates = candidate_set! {
        OptionPrimaryKey => OptionPrimaryKeyBound {
            key: String => &key.domain,
        }
    };
    scan_candidates(
        candidates,
        fetch,
        |key| reader.table::<OptionTable>().get(key),
        |lower, upper, visitor| reader.table::<OptionTable>().scan(lower, upper, visitor),
        |row| Ok((key.predicate)(&row.key)?),
        collector,
    )
}

fn query_sessions<R, C>(
    reader: &R,
    session_id: ValueFilter<String>,
    fetch: usize,
    collector: &mut C,
) -> SystemStoreResult<()>
where
    R: StoreReader,
    C: RowCollector<SessionRow> + ?Sized,
{
    let candidates = candidate_set! {
        SessionPrimaryKey => SessionPrimaryKeyBound {
            session_id: String => &session_id.domain,
        }
    };
    scan_candidates(
        candidates,
        fetch,
        |key| reader.table::<SessionTable>().get(key),
        |lower, upper, visitor| reader.table::<SessionTable>().scan(lower, upper, visitor),
        |row| Ok((session_id.predicate)(&row.session_id)?),
        collector,
    )
}
