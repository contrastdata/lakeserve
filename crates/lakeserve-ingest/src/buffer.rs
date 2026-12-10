use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};

use arrow::array::RecordBatch;
use tokio::sync::{Notify, oneshot};
use tokio::time::{Instant, sleep_until, timeout};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use uuid::Uuid;

use crate::{
    Append, BufferOptions, Busy, Committed, InsertError, InsertPressure, Pressure, Reserve,
    TableKey, Work,
};

/// The rows of inserts, buffered by table and committed together: see the crate's documentation.
pub struct Buffer<A: Append> {
    inner: Arc<Inner<A>>,
}

impl<A: Append> Clone for Buffer<A> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

struct Inner<A: Append> {
    append: A,
    pressure: Box<dyn Pressure>,
    memory: Box<dyn Reserve>,
    options: BufferOptions,
    tables: Mutex<Tables<A>>,
    /// The bytes of rows buffered over all tables, those of commits in progress included.
    buffered: AtomicUsize,
    closing: CancellationToken,
    tasks: TaskTracker,
    counters: Counters,
}

struct Tables<A: Append> {
    by_uuid: HashMap<Uuid, Arc<Table<A>>>,
    closed: bool,
}

/// One table's buffer, kept by the task that commits to it.
struct Table<A: Append> {
    uuid: Uuid,
    /// What the table's inserts are ranked by among the work of the server's queries.
    work: Arc<Work>,
    pending: Mutex<Vec<Statement<A>>>,
    /// Told when a statement's rows arrive.
    arrived: Notify,
    /// Whether a background pressure refresh is already running for this table.
    refreshing: AtomicBool,
}

struct Statement<A: Append> {
    key: TableKey,
    batches: Vec<RecordBatch>,
    reservation: Reservation<A>,
    answer: oneshot::Sender<Result<i64, Arc<A::Error>>>,
}

struct Reservation<A: Append> {
    inner: Weak<Inner<A>>,
    bytes: usize,
}

impl<A: Append> Drop for Reservation<A> {
    fn drop(&mut self) {
        if let Some(inner) = self.inner.upgrade() {
            inner.memory.shrink(self.bytes);
            inner.buffered.fetch_sub(self.bytes, Ordering::AcqRel);
        }
    }
}

#[derive(Debug, Default)]
struct Counters {
    statements: AtomicU64,
    rows: AtomicU64,
    commits: AtomicU64,
    failed_commits: AtomicU64,
    refused: AtomicU64,
    tables: AtomicUsize,
}

/// What a buffer did since it started, and holds now.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct BufferStats {
    /// Statements whose rows the buffer took.
    pub statements: u64,
    /// The rows of those statements.
    pub rows: u64,
    /// Commits that succeeded and that failed.
    pub commits: u64,
    pub failed_commits: u64,
    /// Statements refused for want of room or for the backlog of their table.
    pub refused: u64,
    /// The bytes of rows buffered now, those of commits in progress included.
    pub buffered_bytes: usize,
    /// The tables the buffer keeps now.
    pub tables: usize,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl<A: Append> Buffer<A> {
    pub fn new(
        append: A,
        pressure: Box<dyn Pressure>,
        memory: Box<dyn Reserve>,
        options: BufferOptions,
    ) -> Self {
        Self {
            inner: Arc::new(Inner {
                append,
                pressure,
                memory,
                options,
                tables: Mutex::new(Tables {
                    by_uuid: HashMap::new(),
                    closed: false,
                }),
                buffered: AtomicUsize::new(0),
                closing: CancellationToken::new(),
                tasks: TaskTracker::new(),
                counters: Counters::default(),
            }),
        }
    }

    pub fn options(&self) -> &BufferOptions {
        &self.inner.options
    }

    /// The identity under which the work of inserts into `table` is ranked: the same for as
    /// long as the buffer keeps the table, which it does while rows come at least every
    /// [`BufferOptions::idle`]. `None` once the buffer is closed.
    pub fn work(&self, table: &TableKey) -> Option<Arc<Work>> {
        let mut tables = lock(&self.inner.tables);
        let table = self.inner.table(&mut tables, table)?;
        Some(Arc::clone(&table.work))
    }

    /// Checks whether an insert committing on its own may proceed.
    pub async fn check_direct_insert(&self, table: &TableKey) -> Result<(), InsertError<A::Error>> {
        let inner = &self.inner;
        if let InsertPressure::Reject { retry_after } =
            inner.refresh(table).await.ok_or(InsertError::Closed)?
        {
            inner.counters.refused.fetch_add(1, Ordering::Relaxed);
            return Err(InsertError::Busy {
                retry_after,
                reason: Busy::Backlog,
            });
        }
        Ok(())
    }

    /// Buffers `batches`, `rows` rows that fit `table`, and waits for the commit that holds
    /// them.
    pub async fn insert(
        &self,
        table: &TableKey,
        batches: Vec<RecordBatch>,
        rows: u64,
    ) -> Result<Committed, InsertError<A::Error>> {
        let inner = &self.inner;
        if inner.closing.is_cancelled() {
            return Err(InsertError::Closed);
        }
        let bytes = batches.iter().map(RecordBatch::get_array_memory_size).sum();
        let Some(reservation) = inner.reserve(bytes) else {
            inner.counters.refused.fetch_add(1, Ordering::Relaxed);
            return Err(InsertError::Busy {
                retry_after: inner.options.retry_after,
                reason: Busy::Memory,
            });
        };
        if matches!(
            inner.pressure.current(table),
            Some(InsertPressure::Reject { .. })
        ) {
            self.check_direct_insert(table).await?;
        }
        let (answer, answered) = oneshot::channel();
        {
            let mut tables = lock(&inner.tables);
            let Some(buffer) = inner.table(&mut tables, table) else {
                return Err(InsertError::Closed);
            };
            lock(&buffer.pending).push(Statement {
                key: table.clone(),
                batches,
                reservation,
                answer,
            });
            buffer.arrived.notify_one();
        }
        inner.counters.statements.fetch_add(1, Ordering::Relaxed);
        inner.counters.rows.fetch_add(rows, Ordering::Relaxed);
        match answered.await {
            Ok(Ok(snapshot_id)) => Ok(Committed { snapshot_id }),
            Ok(Err(e)) => Err(InsertError::Commit(e)),
            Err(_) => Err(InsertError::Closed),
        }
    }

    /// Stops taking rows, commits what is buffered and returns once every statement is answered.
    pub async fn close(&self) {
        let inner = &self.inner;
        {
            let mut tables = lock(&inner.tables);
            tables.closed = true;
            inner.closing.cancel();
            for table in tables.by_uuid.values() {
                table.arrived.notify_one();
            }
        }
        inner.tasks.close();
        inner.tasks.wait().await;
    }

    pub fn stats(&self) -> BufferStats {
        let counters = &self.inner.counters;
        let load = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        BufferStats {
            statements: load(&counters.statements),
            rows: load(&counters.rows),
            commits: load(&counters.commits),
            failed_commits: load(&counters.failed_commits),
            refused: load(&counters.refused),
            buffered_bytes: self.inner.buffered.load(Ordering::Relaxed),
            tables: counters.tables.load(Ordering::Relaxed),
        }
    }
}

impl<A: Append> Inner<A> {
    async fn refresh(&self, key: &TableKey) -> Option<InsertPressure> {
        self.closing
            .run_until_cancelled(self.pressure.refresh(key))
            .await
    }

    /// Refreshes pressure in the background, at most one read per table at a time, so unknown or
    /// failed pressure reads never block an insert inline.
    fn spawn_refresh(self: &Arc<Self>, table: &Arc<Table<A>>, key: TableKey) {
        if self.closing.is_cancelled()
            || table
                .refreshing
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .is_err()
        {
            return;
        }
        let inner = Arc::clone(self);
        let table = Arc::clone(table);
        self.tasks.spawn(async move {
            struct Clear<'a>(&'a AtomicBool);
            impl Drop for Clear<'_> {
                fn drop(&mut self) {
                    self.0.store(false, Ordering::Release);
                }
            }
            let _clear = Clear(&table.refreshing);
            let _ = inner.refresh(&key).await;
        });
    }

    /// The buffer of `key`, kept from now on by a task of its own; `None` once closed.
    fn table(self: &Arc<Self>, tables: &mut Tables<A>, key: &TableKey) -> Option<Arc<Table<A>>> {
        if tables.closed {
            return None;
        }
        if let Some(table) = tables.by_uuid.get(&key.uuid) {
            return Some(Arc::clone(table));
        }
        let table = Arc::new(Table {
            uuid: key.uuid,
            work: Work::new(),
            pending: Mutex::new(Vec::new()),
            arrived: Notify::new(),
            refreshing: AtomicBool::new(false),
        });
        tables.by_uuid.insert(key.uuid, Arc::clone(&table));
        self.counters
            .tables
            .store(tables.by_uuid.len(), Ordering::Relaxed);
        self.tasks
            .spawn(Arc::clone(self).commit_loop(Arc::clone(&table)));
        Some(table)
    }

    fn reserve(self: &Arc<Self>, bytes: usize) -> Option<Reservation<A>> {
        let max = self.options.max_size;
        let fits = self
            .buffered
            .try_update(Ordering::AcqRel, Ordering::Acquire, |held| {
                held.checked_add(bytes).filter(|total| *total <= max)
            })
            .is_ok();
        if fits && !self.memory.try_grow(bytes) {
            self.buffered.fetch_sub(bytes, Ordering::AcqRel);
            return None;
        }
        fits.then(|| Reservation {
            inner: Arc::downgrade(self),
            bytes,
        })
    }

    /// Commits the rows of `table` as they arrive, one commit at a time, until the table has
    /// been idle for [`BufferOptions::idle`] or the buffer closes with nothing left for it.
    async fn commit_loop(self: Arc<Self>, table: Arc<Table<A>>) {
        let mut last_commit: Option<Instant> = None;
        loop {
            let Some(key) = self.wait_for_rows(&table).await else {
                return;
            };
            let extra = if last_commit.is_some() && self.pressure.current(&key).is_some() {
                match self.refresh(&key).await {
                    Some(InsertPressure::Slow { extra_interval }) => extra_interval,
                    Some(InsertPressure::Reject { retry_after }) => retry_after,
                    _ => std::time::Duration::ZERO,
                }
            } else {
                self.spawn_refresh(&table, key.clone());
                std::time::Duration::ZERO
            };
            if let Some(last) = last_commit {
                let due = last + self.options.interval + extra;
                while Instant::now() < due
                    && !self.closing.is_cancelled()
                    && self.waiting_bytes(&table) < self.options.commit_size
                {
                    tokio::select! {
                        () = sleep_until(due) => {}
                        () = table.arrived.notified() => {}
                        () = self.closing.cancelled() => {}
                    }
                }
            }
            let statements = {
                let mut pending = lock(&table.pending);
                match pending.iter().position(|s| s.key != key) {
                    Some(n) => pending.drain(..n).collect(),
                    None => std::mem::take(&mut *pending),
                }
            };
            self.commit(&key, &table.work, statements).await;
            last_commit = Some(Instant::now());
        }
    }

    fn waiting_bytes(&self, table: &Table<A>) -> usize {
        lock(&table.pending)
            .iter()
            .map(|s| s.reservation.bytes)
            .sum()
    }

    /// Waits until `table` has rows: `None` once it is to stop, having been idle or with the
    /// buffer closed, and the buffer no longer keeps it.
    async fn wait_for_rows(&self, table: &Arc<Table<A>>) -> Option<TableKey> {
        loop {
            if let Some(first) = lock(&table.pending).first() {
                return Some(first.key.clone());
            }
            let idle = self.closing.is_cancelled()
                || timeout(self.options.idle, async {
                    tokio::select! {
                        () = table.arrived.notified() => {}
                        () = self.closing.cancelled() => {}
                    }
                })
                .await
                .is_err();
            if idle {
                let mut tables = lock(&self.tables);
                if lock(&table.pending).is_empty() {
                    tables.by_uuid.remove(&table.uuid);
                    self.counters
                        .tables
                        .store(tables.by_uuid.len(), Ordering::Relaxed);
                    return None;
                }
            }
        }
    }

    async fn commit(&self, key: &TableKey, work: &Arc<Work>, mut statements: Vec<Statement<A>>) {
        let mut batches = Vec::new();
        for statement in &mut statements {
            batches.append(&mut statement.batches);
        }
        let result = self
            .append
            .append(key, work, batches)
            .await
            .map_err(Arc::new);
        match &result {
            Ok(_) => self.counters.commits.fetch_add(1, Ordering::Relaxed),
            Err(e) => {
                log::warn!(
                    "a commit of {} buffered inserts into {} failed: {e}",
                    statements.len(),
                    key
                );
                self.counters.failed_commits.fetch_add(1, Ordering::Relaxed)
            }
        };
        for statement in statements {
            drop(statement.reservation);
            let _ = statement.answer.send(result.clone());
        }
    }
}
