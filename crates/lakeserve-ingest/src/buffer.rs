use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::time::Duration;

use arrow::array::RecordBatch;
use datafusion_common::utils::memory::RecordBatchMemoryCounter;
use tokio::sync::{Notify, oneshot};
use tokio::time::{Instant, sleep_until, timeout};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use uuid::Uuid;

use crate::policy::Cadence;
use crate::{
    Append, BatchPolicy, BufferOptions, Busy, Committed, InsertError, InsertPressure, Pressure,
    Reserve, TableKey, Work,
};

/// One statement's fitted batches, measured once before deciding whether to buffer them.
/// An IPC batch can share a single allocation across columns and many execution batches.
/// Count its full capacity even for a tiny slice, but only once per statement. Statements
/// can leave the queue independently, so they must never share a reservation.
pub struct FittedRows {
    batches: Vec<RecordBatch>,
    bytes: usize,
}

impl FittedRows {
    pub fn new(batches: Vec<RecordBatch>) -> Self {
        let mut counter = RecordBatchMemoryCounter::new();
        for batch in &batches {
            counter.count_batch_with_array_overhead(batch);
        }
        Self {
            batches,
            // Even a zero-column batch must pin its place through a pressure refresh.
            bytes: counter.memory_usage().max(1),
        }
    }

    pub fn bytes(&self) -> usize {
        self.bytes
    }

    pub fn into_batches(self) -> Vec<RecordBatch> {
        self.batches
    }
}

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
    /// Input, buffered rows and pending publication, across all tables.
    buffered: AtomicUsize,
    /// Additional bytes while replacing one representation of an input with another.
    overlap: AtomicUsize,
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
    pending: Mutex<VecDeque<Group<A>>>,
    /// Also counts reservations in a pressure check or a running commit.
    buffered: Arc<AtomicUsize>,
    /// Told when a statement's rows arrive.
    arrived: Notify,
    /// Whether a background pressure refresh is already running for this table.
    refreshing: AtomicBool,
    /// Wakes statements still checking pressure if this table's writer exits unexpectedly.
    stopped: CancellationToken,
}

/// One contiguous run. Only the tail grows and only the commit task removes the head.
/// A size or count is a flush trigger, not a reason to split a statement or to break up
/// a burst that arrived during the previous commit.
struct Group<A: Append> {
    key: TableKey,
    policy: BatchPolicy,
    first: Instant,
    last: Instant,
    /// Cost of the preceding compatible publication, if it overlapped this group.
    publish_cost: Duration,
    bytes: usize,
    statements: Vec<Statement<A>>,
}

/// A group sent together right after the preceding commit. Remember only
/// its identity and size. No producer or Arrow references survive a commit.
struct Burst {
    key: TableKey,
    policy: BatchPolicy,
    statements: usize,
    bytes: usize,
}

impl<A: Append> Group<A> {
    fn full(&self) -> bool {
        self.bytes >= self.policy.write_threshold()
            || self.statements.len() >= self.policy.statements
    }

    /// A group assembled from small inserts may still be growing when the
    /// previous writer finishes. Only cut it there if the final statement
    /// could have started a writer on its own.
    fn ends_with_full_insert(&self) -> bool {
        self.statements
            .last()
            .is_some_and(|s| s.reservation.bytes >= self.policy.write_threshold())
    }

    fn publishable(&self) -> bool {
        self.bytes >= self.policy.bytes.min(self.policy.buffer_bytes)
            || self.statements.len() >= self.policy.statements
    }

    fn ready_at(
        &self,
        cadence: &Cadence,
        extra: Duration,
        boundary: bool,
        drained: bool,
        previous: Option<&Burst>,
    ) -> Option<Instant> {
        // Under pressure we produce one larger job. A low writer threshold
        // must not turn into an early publication trigger.
        let ready = boundary
            || if extra.is_zero() {
                self.full()
            } else {
                self.publishable()
            };
        if !ready
            && extra.is_zero()
            && cadence.interval > Cadence::MIN_WINDOW * 2
            && let Some(burst) = previous
            && self.key == burst.key
            && self.policy == burst.policy
            && let Some(last) = cadence.last_commit
            && self.follows_reply(last)
        {
            // A producer waiting for a reply cannot send more work. Observe
            // the whole arrival window before comparing two bursts.
            let observed = last + Cadence::MIN_WINDOW;
            if Instant::now() < observed {
                return Some(observed);
            }
            if drained && self.statements.len() >= burst.statements && self.bytes >= burst.bytes {
                return Some(self.last + Cadence::MIN_WINDOW);
            }
        }
        self.policy.deadline(
            self.first,
            cadence.last_commit,
            cadence.interval,
            extra,
            ready,
        )
    }

    fn gap(&self) -> Option<Duration> {
        (self.last - self.first).checked_div((self.statements.len() - 1) as u32)
    }

    /// A periodic feed near the commit interval can look like a burst.
    /// Require a prompt first response as well as a compact group. Late
    /// clients keep the regular cadence.
    fn follows_reply(&self, last: Instant) -> bool {
        const REPLY_WINDOW: Duration = Duration::from_millis(10);
        self.first >= last
            && self.first <= last + REPLY_WINDOW
            && self.last <= last + Cadence::MIN_WINDOW
    }

    fn burst(&self, cadence: &Cadence) -> Option<Burst> {
        (self.policy.write_bytes.is_none()
            && !self.full()
            && self.statements.len() > 1
            && self.follows_reply(cadence.last_commit?))
        .then(|| Burst {
            key: self.key.clone(),
            policy: self.policy,
            statements: self.statements.len(),
            bytes: self.bytes,
        })
    }

    /// Only a full writer group can start a separate publication window.
    /// Explicit publication triggers win even when a writer is ready.
    fn publication_deadline(&self, cadence: &Cadence) -> Option<Instant> {
        if self.bytes < self.policy.write_threshold()
            || self.statements.len() >= self.policy.statements
        {
            return None;
        }
        match self.policy.write_bytes {
            Some(0) => None,
            Some(_) if self.bytes >= self.policy.bytes => None,
            Some(_) => Some(self.first + self.policy.wait.unwrap_or(cadence.interval)),
            // A backlog of two full groups already amortizes the catalog swap.
            None if self.bytes < self.policy.write_threshold().saturating_mul(2)
                && self.ends_with_full_insert() =>
            {
                cadence.publication_deadline(self.first)
            }
            None => None,
        }
    }
}

impl<A: Append> Table<A> {
    fn enqueue(
        &self,
        key: &TableKey,
        policy: BatchPolicy,
        statement: Statement<A>,
        closing: &CancellationToken,
    ) -> Result<(), InsertError<A::Error>> {
        let mut pending = lock(&self.pending);
        // A closing commit task checks the queue under this lock before retiring.
        if closing.is_cancelled() {
            return Err(InsertError::Closed);
        }
        if self.stopped.is_cancelled() {
            return Err(InsertError::WriterStopped);
        }
        let wake = match pending.back_mut() {
            Some(group) if group.key == *key && group.policy == policy => {
                let full = group.full();
                let publishable = group.publishable();
                group.last = Instant::now();
                group.bytes += statement.reservation.bytes;
                group.statements.push(statement);
                // With an explicit writer threshold, earlier jobs may already
                // count towards the limits on the *whole* publication.
                (!full && (group.full() || policy.write_bytes.is_some_and(|n| n > 0)))
                    || (!publishable && group.publishable())
            }
            _ => {
                let first = Instant::now();
                pending.push_back(Group {
                    key: key.clone(),
                    policy,
                    first,
                    last: first,
                    publish_cost: Duration::ZERO,
                    bytes: statement.reservation.bytes,
                    statements: vec![statement],
                });
                // Start the first group's timer or drain the group before this boundary.
                true
            }
        };
        drop(pending);
        if wake {
            self.arrived.notify_one();
        }
        Ok(())
    }
}

struct Statement<A: Append> {
    checkpoint: Option<Box<A::Checkpoint>>,
    batches: Vec<RecordBatch>,
    reservation: Reservation<A>,
    answer: oneshot::Sender<Result<i64, InsertError<A::Error>>>,
}

/// A panic in the writer must not leave a queue without a consumer. Only
/// statements still on the queue are known to have missed publication. The
/// in-flight group's senders drop with the append future, with an unknown result.
struct CommitTask<'a, A: Append> {
    inner: &'a Inner<A>,
    table: &'a Arc<Table<A>>,
    committing: bool,
}

impl<A: Append> Drop for CommitTask<'_, A> {
    fn drop(&mut self) {
        let pending = {
            let mut tables = lock(&self.inner.tables);
            // Normal idle eviction and shutdown already removed this entry.
            // A replacement writer can be running for the same UUID by now.
            if !tables
                .by_uuid
                .get(&self.table.uuid)
                .is_some_and(|t| Arc::ptr_eq(t, self.table))
            {
                return;
            }
            let mut pending = lock(&self.table.pending);
            self.table.stopped.cancel();
            tables.by_uuid.remove(&self.table.uuid);
            self.inner
                .counters
                .tables
                .store(tables.by_uuid.len(), Ordering::Relaxed);
            std::mem::take(&mut *pending)
        };
        if self.committing {
            self.inner
                .counters
                .failed_commits
                .fetch_add(1, Ordering::Relaxed);
        }
        log::error!(
            "an insert writer exited unexpectedly with {} queued groups (commit in progress: {})",
            pending.len(),
            self.committing
        );
        for statement in pending.into_iter().flat_map(|group| group.statements) {
            drop(statement.reservation);
            let _ = statement.answer.send(Err(InsertError::WriterStopped));
        }
    }
}

struct Reservation<A: Append> {
    inner: Weak<Inner<A>>,
    table: Arc<AtomicUsize>,
    bytes: usize,
    overlap: usize,
}

impl<A: Append> Drop for Reservation<A> {
    fn drop(&mut self) {
        let _ = self.resize(0, 0, 0);
    }
}

impl<A: Append> Reservation<A> {
    /// Trade one representation for the next, including the final handoff to
    /// prepared files. Grow the pool only by the net increase. A conversion
    /// may move bytes from overlap to primary even in a completely full pool.
    fn resize(&mut self, bytes: usize, overlap: usize, limit: usize) -> Result<(), Busy> {
        if (bytes, overlap) == (self.bytes, self.overlap) {
            return Ok(());
        }
        let inner = self.inner.upgrade().ok_or(Busy::Memory)?;
        let before = self.bytes + self.overlap;
        let after = bytes.checked_add(overlap).ok_or(Busy::Memory)?;
        let growth = bytes.saturating_sub(self.bytes);
        if growth > 0 && !reserve(&self.table, growth, limit) {
            return Err(Busy::TableMemory);
        }
        if !inner.try_grow(growth, after.saturating_sub(before)) {
            self.table.fetch_sub(growth, Ordering::AcqRel);
            return Err(Busy::Memory);
        }
        if after < before {
            inner.memory.shrink(before - after);
        }
        if bytes < self.bytes {
            let released = self.bytes - bytes;
            self.table.fetch_sub(released, Ordering::AcqRel);
            inner.buffered.fetch_sub(released, Ordering::AcqRel);
        }
        if overlap > self.overlap {
            inner
                .overlap
                .fetch_add(overlap - self.overlap, Ordering::Relaxed);
        } else if overlap < self.overlap {
            inner
                .overlap
                .fetch_sub(self.overlap - overlap, Ordering::Relaxed);
        }
        self.bytes = bytes;
        self.overlap = overlap;
        Ok(())
    }
}

#[derive(Debug, Default)]
struct Counters {
    statements: AtomicU64,
    rows: AtomicU64,
    commits: AtomicU64,
    failed_commits: AtomicU64,
    writer_jobs: AtomicU64,
    staged_files: AtomicU64,
    staged_data_bytes: AtomicU64,
    staged_input_bytes: AtomicU64,
    staged_commits: AtomicU64,
    combined_commits: AtomicU64,
    writer_micros: AtomicU64,
    collection_micros: AtomicU64,
    publish_micros: AtomicU64,
    refused: AtomicU64,
    table_full: AtomicU64,
    backlog: AtomicU64,
    queue_micros: AtomicU64,
    commit_micros: AtomicU64,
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
    /// Jobs that prepared files separately from publishing the snapshot.
    pub writer_jobs: u64,
    pub staged_files: u64,
    /// Fitted input and actual Parquet bytes for the same completed writer jobs.
    pub staged_input_bytes: u64,
    pub staged_data_bytes: u64,
    /// Successful publications of staged files, and the subset combining jobs.
    pub staged_commits: u64,
    pub combined_commits: u64,
    pub writer_time: Duration,
    /// Time waiting for additional rows after a writer has finished.
    pub collection_time: Duration,
    pub publish_time: Duration,
    /// Statements refused for want of room or for the backlog of their table.
    pub refused: u64,
    /// Of the refusals, how many were for one table's buffer or file backlog.
    pub table_full: u64,
    pub backlog: u64,
    /// Total time of the oldest statement of each group before starting a commit, and
    /// time in append (including admission), for successful and failed commits together.
    pub queue_time: Duration,
    pub commit_time: Duration,
    /// Bytes reserved from receipt through publication.
    pub buffered_bytes: usize,
    /// Extra pool memory held during a conversion, at most the bytes of its input.
    pub overlap_bytes: usize,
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
                overlap: AtomicUsize::new(0),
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
            inner.counters.backlog.fetch_add(1, Ordering::Relaxed);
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
        self.insert_with_policy(
            table,
            self.options().default_policy(),
            FittedRows::new(batches),
            rows,
        )
        .await
    }

    /// Like [insert](Self::insert), with the policy bound when the table was resolved.
    pub async fn insert_with_policy(
        &self,
        table: &TableKey,
        policy: BatchPolicy,
        fitted: FittedRows,
        rows: u64,
    ) -> Result<Committed, InsertError<A::Error>> {
        self.begin_input(table, policy, fitted.bytes)?
            .insert(policy, fitted, rows)
            .await
    }

    /// Begin receiving a statement. A single request may exceed its table's
    /// share and commit directly, but still competes for server memory.
    pub fn begin_input(
        &self,
        table: &TableKey,
        policy: BatchPolicy,
        bytes: usize,
    ) -> Result<Input<A>, InsertError<A::Error>> {
        let inner = &self.inner;
        let limit = policy.buffer_bytes;
        let bytes = bytes.max(1);
        let buffer = {
            let mut tables = lock(&inner.tables);
            let buffer = inner.table(&mut tables, table).ok_or(InsertError::Closed)?;
            // Pin this queue through upload and pressure checks. Eviction uses the same lock.
            if !reserve(&buffer.buffered, bytes, limit.max(bytes)) {
                return Err(inner.full(Busy::TableMemory, limit));
            }
            buffer
        };
        if !inner.try_grow(bytes, bytes) {
            buffer.buffered.fetch_sub(bytes, Ordering::AcqRel);
            return Err(inner.full(Busy::Memory, limit));
        }
        let reservation = Reservation {
            inner: Arc::downgrade(inner),
            table: Arc::clone(&buffer.buffered),
            bytes,
            overlap: 0,
        };
        Ok(Input {
            owner: self.clone(),
            key: table.clone(),
            buffer,
            reservation,
            limit,
        })
    }

    /// A server stopping its buffer can abandon uploads that have no rows queued.
    pub async fn closing(&self) {
        self.inner.closing.cancelled().await;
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
            writer_jobs: load(&counters.writer_jobs),
            staged_files: load(&counters.staged_files),
            staged_data_bytes: load(&counters.staged_data_bytes),
            staged_input_bytes: load(&counters.staged_input_bytes),
            staged_commits: load(&counters.staged_commits),
            combined_commits: load(&counters.combined_commits),
            writer_time: Duration::from_micros(load(&counters.writer_micros)),
            collection_time: Duration::from_micros(load(&counters.collection_micros)),
            publish_time: Duration::from_micros(load(&counters.publish_micros)),
            refused: load(&counters.refused),
            table_full: load(&counters.table_full),
            backlog: load(&counters.backlog),
            queue_time: Duration::from_micros(load(&counters.queue_micros)),
            commit_time: Duration::from_micros(load(&counters.commit_micros)),
            buffered_bytes: self.inner.buffered.load(Ordering::Relaxed),
            overlap_bytes: self.inner.overlap.load(Ordering::Relaxed),
            tables: counters.tables.load(Ordering::Relaxed),
        }
    }
}

/// An insert's reservation before it reaches the queue. Cancelling a receive,
/// decode or fit drops the same credit that would travel with its rows.
pub struct Input<A: Append> {
    owner: Buffer<A>,
    key: TableKey,
    buffer: Arc<Table<A>>,
    reservation: Reservation<A>,
    limit: usize,
}

impl<A: Append> Input<A> {
    /// Reserve for the next representation and any distinct bytes still needed
    /// from the old one. Charge the larger to the insert budget and the smaller
    /// as temporary space in the same server pool. Thus conversions together
    /// need at most one extra buffer. Never wait with a partial reservation.
    pub fn resize(&mut self, bytes: usize, live: usize) -> Result<(), InsertError<A::Error>> {
        let inner = &self.owner.inner;
        if inner.closing.is_cancelled() {
            return Err(InsertError::Closed);
        }
        if self.buffer.stopped.is_cancelled() {
            return Err(InsertError::WriterStopped);
        }
        let primary = bytes.max(live).max(1);
        self.reservation
            .resize(primary, bytes.min(live), self.limit.max(primary))
            .map_err(|reason| inner.full(reason, self.limit))
    }

    /// Convert the input credit into the fitted rows' reservation. Check the
    /// current policy again in case it changed while the statement arrived.
    pub async fn insert(
        self,
        policy: BatchPolicy,
        fitted: FittedRows,
        rows: u64,
    ) -> Result<Committed, InsertError<A::Error>> {
        self.insert_with_checkpoint(policy, fitted, rows, None)
            .await
    }

    /// Keep progress with the rows until their publication, even on disconnect.
    pub async fn insert_with_checkpoint(
        mut self,
        policy: BatchPolicy,
        fitted: FittedRows,
        rows: u64,
        checkpoint: Option<A::Checkpoint>,
    ) -> Result<Committed, InsertError<A::Error>> {
        self.resize(fitted.bytes, 0)?;
        if fitted.bytes > policy.buffer_bytes
            || (policy.buffer_bytes < self.limit
                && self.buffer.buffered.load(Ordering::Acquire) > policy.buffer_bytes)
        {
            return Err(self
                .owner
                .inner
                .full(Busy::TableMemory, policy.buffer_bytes));
        }
        let Self {
            owner,
            key,
            buffer,
            reservation,
            ..
        } = self;
        let table = &key;
        let inner = &owner.inner;
        let batches = fitted.batches;
        if matches!(
            inner.pressure.current(table),
            Some(InsertPressure::Reject { .. })
        ) {
            buffer
                .stopped
                .run_until_cancelled(owner.check_direct_insert(table))
                .await
                .ok_or(InsertError::WriterStopped)??;
        }
        let (answer, answered) = oneshot::channel();
        buffer.enqueue(
            table,
            policy,
            Statement {
                checkpoint: checkpoint.map(Box::new),
                batches,
                reservation,
                answer,
            },
            &inner.closing,
        )?;
        inner.counters.statements.fetch_add(1, Ordering::Relaxed);
        inner.counters.rows.fetch_add(rows, Ordering::Relaxed);
        let snapshot_id = answered
            .await
            .map_err(|_| InsertError::CommitStateUnknown)??;
        Ok(Committed { snapshot_id })
    }
}

fn reserve(counter: &AtomicUsize, bytes: usize, max: usize) -> bool {
    counter
        .try_update(Ordering::AcqRel, Ordering::Acquire, |held| {
            held.checked_add(bytes).filter(|total| *total <= max)
        })
        .is_ok()
}

impl<A: Append> Inner<A> {
    fn full(&self, reason: Busy, limit: usize) -> InsertError<A::Error> {
        self.counters.refused.fetch_add(1, Ordering::Relaxed);
        let reason = if reason == Busy::TableMemory && limit < self.options.max_size {
            self.counters.table_full.fetch_add(1, Ordering::Relaxed);
            Busy::TableMemory
        } else {
            Busy::Memory
        };
        InsertError::Busy {
            retry_after: self.options.retry_after,
            reason,
        }
    }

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
            pending: Mutex::default(),
            buffered: Arc::default(),
            arrived: Notify::new(),
            refreshing: AtomicBool::new(false),
            stopped: CancellationToken::new(),
        });
        tables.by_uuid.insert(key.uuid, Arc::clone(&table));
        self.counters
            .tables
            .store(tables.by_uuid.len(), Ordering::Relaxed);
        self.tasks
            .spawn(Arc::clone(self).commit_loop(Arc::clone(&table)));
        Some(table)
    }

    fn try_grow(&self, bytes: usize, pool: usize) -> bool {
        if bytes > 0 && !reserve(&self.buffered, bytes, self.options.max_size) {
            return false;
        }
        if pool > 0 && !self.memory.try_grow(pool) {
            self.buffered.fetch_sub(bytes, Ordering::AcqRel);
            return false;
        }
        true
    }

    /// Once a second job is ready its input is already charged. Leave room
    /// for another writer in both budgets, including any uploads in flight.
    fn has_room(&self, table: &Table<A>, policy: BatchPolicy) -> bool {
        let needed = policy.write_threshold();
        self.options
            .max_size
            .saturating_sub(self.buffered.load(Ordering::Relaxed))
            >= needed
            && policy
                .buffer_bytes
                .saturating_sub(table.buffered.load(Ordering::Relaxed))
                >= needed
    }

    /// Commits the rows of `table` as they arrive, one commit at a time, until the table has
    /// been idle for [`BufferOptions::idle`] or the buffer closes with nothing left for it.
    async fn commit_loop(self: Arc<Self>, table: Arc<Table<A>>) {
        let mut task = CommitTask {
            inner: &self,
            table: &table,
            committing: false,
        };
        let mut cadence = Cadence::new(self.options.interval);
        let mut previous = None;
        loop {
            let Some(key) = self.wait_for_rows(&table).await else {
                return;
            };
            let extra = if cadence.last_commit.is_some() && self.pressure.current(&key).is_some() {
                match self.refresh(&key).await {
                    Some(InsertPressure::Slow { extra_interval }) => extra_interval,
                    Some(InsertPressure::Reject { retry_after }) => retry_after,
                    _ => std::time::Duration::ZERO,
                }
            } else {
                self.spawn_refresh(&table, key.clone());
                std::time::Duration::ZERO
            };
            while !self.closing.is_cancelled() {
                let due = {
                    let pending = lock(&table.pending);
                    pending.front().and_then(|group| {
                        let drained = previous.is_some()
                            && group.bytes < group.policy.buffer_bytes / 2
                            && table.buffered.load(Ordering::Relaxed) == group.bytes
                            && self.buffered.load(Ordering::Relaxed) < self.options.max_size / 2;
                        group.ready_at(
                            &cadence,
                            extra,
                            pending.len() > 1,
                            drained,
                            previous.as_ref(),
                        )
                    })
                };
                let Some(due) = due else {
                    break;
                };
                if due <= Instant::now() {
                    break;
                }
                tokio::select! {
                    () = sleep_until(due) => continue,
                    () = table.arrived.notified() => {}
                    () = self.closing.cancelled() => break,
                }
            }
            let (group, boundary) = {
                let mut pending = lock(&table.pending);
                (pending.pop_front(), !pending.is_empty())
            };
            if let Some(group) = group {
                let first = group.first;
                let started = Instant::now();
                self.counters.queue_micros.fetch_add(
                    started.duration_since(first).as_micros() as u64,
                    Ordering::Relaxed,
                );
                task.committing = true;
                let window = if boundary || !extra.is_zero() || self.closing.is_cancelled() {
                    None
                } else {
                    group.publication_deadline(&cadence)
                };
                let gap = group.gap();
                let burst = if !boundary && extra.is_zero() {
                    group.burst(&cadence)
                } else {
                    None
                };
                let success = self
                    .commit(&table, group, window.filter(|deadline| *deadline > started))
                    .await;
                previous = burst.filter(|_| success);
                let end = Instant::now();
                cadence.observe(first, end, gap);
                task.committing = false;
                self.counters
                    .commit_micros
                    .fetch_add((end - started).as_micros() as u64, Ordering::Relaxed);
            }
        }
    }

    /// Waits until `table` has rows: `None` once it is to stop, having been idle or with the
    /// buffer closed, and the buffer no longer keeps it.
    async fn wait_for_rows(&self, table: &Arc<Table<A>>) -> Option<TableKey> {
        loop {
            if let Some(first) = lock(&table.pending).front() {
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
                if (self.closing.is_cancelled() || table.buffered.load(Ordering::Acquire) == 0)
                    && lock(&table.pending).is_empty()
                {
                    tables.by_uuid.remove(&table.uuid);
                    self.counters
                        .tables
                        .store(tables.by_uuid.len(), Ordering::Relaxed);
                    return None;
                }
            }
        }
    }

    async fn commit(
        &self,
        table: &Table<A>,
        mut group: Group<A>,
        deadline: Option<Instant>,
    ) -> bool {
        // A single job with checkpoints also needs the one-shot publisher.
        // Never extend the collection window for it.
        let deadline = deadline.or_else(|| {
            group
                .statements
                .iter()
                .any(|s| s.checkpoint.is_some())
                .then(Instant::now)
        });
        let result = match deadline {
            Some(until) => self.staged(table, &mut group, until).await,
            None => {
                async {
                    let _admitted = self.append.admit().await?;
                    self.append
                        .append(&group.key, &table.work, take_rows(&mut group.statements))
                        .await
                }
                .await
            }
        }
        .map_err(Arc::new);
        match &result {
            Ok(_) => self.counters.commits.fetch_add(1, Ordering::Relaxed),
            Err(e) => {
                log::warn!(
                    "a commit of {} buffered inserts into {} failed: {e}",
                    group.statements.len(),
                    group.key
                );
                self.counters.failed_commits.fetch_add(1, Ordering::Relaxed)
            }
        };
        for statement in group.statements {
            drop(statement.reservation);
            let _ = statement
                .answer
                .send(result.clone().map_err(InsertError::Commit));
        }
        result.is_ok()
    }

    /// Write a bounded sequence of batches, then publish the files exactly
    /// once. No admission or execution permit spans a wait for more input.
    async fn staged(
        &self,
        table: &Table<A>,
        group: &mut Group<A>,
        until: Instant,
    ) -> Result<i64, A::Error> {
        let key = &group.key;
        let policy = group.policy;
        let mut bytes = group.bytes;
        let statements = &mut group.statements;
        // Stop after the job crossing a limit. Individual inserts always stay
        // whole, including one with very high partition fanout.
        const MAX_JOBS: usize = 8;
        const MAX_FILES: usize = 1024;
        const MAX_STATEMENTS: usize = 8192;
        let mut previous = None;
        let mut prior_count = 0;
        let mut prior_data = 0;
        let mut input = bytes;
        let mut prior_bytes = 0;
        let mut start = 0;
        let mut jobs = 0;
        let mut last = false;
        let (files, admitted) = loop {
            let now = Instant::now();
            let job = async {
                let permit = self.append.admit().await?;
                let started = Instant::now();
                self.append
                    .write(
                        key,
                        &table.work,
                        take_rows(&mut statements[start..]),
                        previous,
                    )
                    .await
                    .map(|stage| (stage, permit, started.elapsed()))
            }
            .await;
            self.counters
                .writer_micros
                .fetch_add(now.elapsed().as_micros() as u64, Ordering::Relaxed);
            let (stage, permit, cost) = job?;
            jobs += 1;
            // The stage is cumulative, the observation belongs to this job only.
            let files = stage.count.saturating_sub(prior_count);
            let encoded = stage.data_bytes.saturating_sub(prior_data);
            self.counters
                .staged_files
                .fetch_add(files as u64, Ordering::Relaxed);
            self.counters
                .staged_data_bytes
                .fetch_add(encoded, Ordering::Relaxed);
            self.counters
                .staged_input_bytes
                .fetch_add(input as u64, Ordering::Relaxed);
            self.counters.writer_jobs.fetch_add(1, Ordering::Relaxed);
            prior_data = stage.data_bytes;
            prior_count = stage.count;
            let reserved = retain_output(
                &mut statements[start..],
                stage.bytes.saturating_sub(prior_bytes),
                policy.buffer_bytes,
            );
            prior_bytes = stage.bytes;
            if last
                || !reserved
                || jobs >= MAX_JOBS
                || stage.count >= MAX_FILES
                || statements.len() >= MAX_STATEMENTS
                || self.closing.is_cancelled()
                || Instant::now() >= until
            {
                // In particular, never queue for a second admission with
                // more output than the buffer could reserve.
                break (stage.files, Some(permit));
            }
            let (mut next, publish) = if policy.write_bytes.is_none() {
                // Do not spend a full writer's latency budget waiting for more
                // input. Only combine ready work if the last catalog operation
                // could have paid for the next write at this encoding rate.
                if group.publish_cost.is_zero()
                    || cost > group.publish_cost
                    || !self.has_room(table, policy)
                {
                    break (stage.files, Some(permit));
                }
                let goal = policy.writer_target(input, files, encoded, stage.unfilled_file_target);
                let remaining = until
                    .saturating_duration_since(Instant::now())
                    .min(group.publish_cost);
                let Some(next) = lock(&table.pending).pop_front_if(|front| {
                    front.key == *key
                        && front.policy == policy
                        && front.bytes >= goal
                        && front.ends_with_full_insert()
                        && cost
                            .as_nanos()
                            .saturating_mul(front.bytes.max(input) as u128)
                            <= remaining.as_nanos().saturating_mul(input as u128)
                }) else {
                    break (stage.files, Some(permit));
                };
                drop(permit);
                (next, true)
            } else {
                drop(permit);
                let waiting = Instant::now();
                let next = self
                    .next_writer(table, key, policy, until, bytes, statements.len())
                    .await;
                self.counters
                    .collection_micros
                    .fetch_add(waiting.elapsed().as_micros() as u64, Ordering::Relaxed);
                let Some(next) = next else {
                    break (stage.files, None);
                };
                next
            };
            last = publish;
            start = statements.len();
            input = next.bytes;
            bytes = bytes.saturating_add(next.bytes);
            statements.append(&mut next.statements);
            previous = Some(stage.files);
        };
        let now = Instant::now();
        let mut published_in = Duration::ZERO;
        let result = async {
            let _admitted = match admitted {
                Some(permit) => permit,
                None => self.append.admit().await?,
            };
            let checkpoints = statements
                .iter_mut()
                .filter_map(|s| s.checkpoint.take().map(|c| *c))
                .collect();
            let started = Instant::now();
            let result = self
                .append
                .publish(key, &table.work, files, checkpoints)
                .await;
            published_in = started.elapsed();
            result
        }
        .await;
        self.counters
            .publish_micros
            .fetch_add(now.elapsed().as_micros() as u64, Ordering::Relaxed);
        if result.is_ok() {
            // Don't retain a sample across idle time or a policy/schema boundary.
            if policy.write_bytes.is_none()
                && let Some(front) = lock(&table.pending).front_mut()
                && front.key == *key
                && front.policy == policy
            {
                front.publish_cost = published_in;
            }
            self.counters.staged_commits.fetch_add(1, Ordering::Relaxed);
            if jobs > 1 {
                self.counters
                    .combined_commits
                    .fetch_add(1, Ordering::Relaxed);
            }
        }
        result
    }

    /// Explicit triggers can wait for more input. The boolean marks the last job.
    /// An incompatible group stays in the queue for the next publication.
    async fn next_writer(
        &self,
        table: &Table<A>,
        key: &TableKey,
        policy: BatchPolicy,
        until: Instant,
        bytes: usize,
        statements: usize,
    ) -> Option<(Group<A>, bool)> {
        loop {
            {
                let mut pending = lock(&table.pending);
                let expired = Instant::now() >= until || self.closing.is_cancelled();
                if let Some(front) = pending.front() {
                    if &front.key != key || front.policy != policy || front.first > until {
                        return None;
                    }
                    let publish = expired
                        || pending.len() > 1
                        || statements.saturating_add(front.statements.len()) >= policy.statements
                        || bytes.saturating_add(front.bytes) >= policy.bytes;
                    if front.full() || publish {
                        return pending.pop_front().map(|group| (group, publish));
                    }
                } else if expired {
                    return None;
                }
            }
            tokio::select! {
                () = table.arrived.notified() => {}
                () = sleep_until(until) => {}
                () = self.closing.cancelled() => {}
            }
        }
    }
}

/// Trade input reservations for the descriptors added by this job and
/// outstanding replies. Never wait for input if the extra charge was refused.
fn retain_output<A: Append>(statements: &mut [Statement<A>], bytes: usize, limit: usize) -> bool {
    let mut needed = bytes.saturating_add(std::mem::size_of_val(statements));
    for statement in &mut *statements {
        let keep = needed.min(statement.reservation.bytes);
        needed -= keep;
        let _ = statement.reservation.resize(keep, 0, limit);
    }
    let first = &mut statements[0].reservation;
    needed == 0
        || first
            .bytes
            .checked_add(needed)
            .is_some_and(|bytes| first.resize(bytes, 0, limit).is_ok())
}

fn take_rows<A: Append>(statements: &mut [Statement<A>]) -> Vec<RecordBatch> {
    if let [only] = statements {
        return std::mem::take(&mut only.batches);
    }
    // Dropping the vectors also releases their backing allocations. A single
    // request can contain thousands of small IPC batches.
    let mut batches = Vec::with_capacity(statements.iter().map(|s| s.batches.len()).sum());
    for statement in statements {
        batches.extend(std::mem::take(&mut statement.batches));
    }
    batches
}
