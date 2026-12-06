//! One table's ingest: the shared state, the writer task that owns the journal and commits
//! appends in groups, and the publisher task that commits buffered frames to the table.

use std::collections::VecDeque;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use arrow::array::RecordBatch;
use arrow::buffer::Buffer;
use arrow::datatypes::SchemaRef;
use lakeserve_memory::{Area, AreaHeld, InArea, current_area, in_area};
use tokio::sync::{Notify, mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tokio::time::Instant;

use crate::codec;
use crate::config::{IngestConfig, SyncMode};
use crate::error::{BusyReason, IngestError, Result};
use crate::fs::FileSystem;
use crate::journal::{self, Counters, FrameRef, HEADER_LEN, Journal};
use crate::metrics::Metrics;
use crate::schema::{self, Unknown};
use crate::sink::{IngestSink, Pressure, PublishGate, TableId};

/// A schema that failed an append is read again from the table unless it is fresher than this.
const SCHEMA_RECHECK: Duration = Duration::from_secs(1);
/// Published batches are joined up to about this size.
const COALESCE_BYTES: usize = 32 << 20;
const MEMORY_RETRY: Duration = Duration::from_millis(100);
const PAUSED_RETRY: Duration = Duration::from_secs(5);

/// What every table of one service shares.
pub(crate) struct Context {
    pub(crate) config: IngestConfig,
    pub(crate) sink: Arc<dyn IngestSink>,
    pub(crate) gate: Arc<dyn PublishGate>,
    pub(crate) fs: Arc<dyn FileSystem>,
    pub(crate) metrics: Metrics,
    pub(crate) budget: CommitBudget,
    pub(crate) closing: AtomicBool,
}

/// The commit-rate budget shared by all tables: commits start at least an interval apart.
pub(crate) struct CommitBudget {
    interval: Duration,
    next: Mutex<Option<Instant>>,
}

impl CommitBudget {
    pub(crate) fn new(commits_per_second: u32) -> Self {
        Self {
            interval: Duration::from_secs(1) / commits_per_second.max(1),
            next: Mutex::new(None),
        }
    }

    async fn acquire(&self) {
        let at = {
            let mut next = self.next.lock().unwrap_or_else(PoisonError::into_inner);
            let now = Instant::now();
            let at = next.map_or(now, |next| next.max(now));
            *next = Some(at + self.interval);
            at
        };
        tokio::time::sleep_until(at).await;
    }
}

/// Runs file work off the async threads when the file system blocks. `None` when the work was
/// cancelled with the runtime or panicked.
pub(crate) async fn blocking<T: Send + 'static>(
    fs: &Arc<dyn FileSystem>,
    work: impl FnOnce() -> T + Send + 'static,
) -> Option<T> {
    if fs.blocking() {
        let area = current_area();
        tokio::task::spawn_blocking(move || match area {
            Some(area) => in_area(area, work),
            None => work(),
        })
        .await
        .inspect_err(|error| log::error!("an ingest file task failed: {error}"))
        .ok()
    } else {
        Some(work())
    }
}

/// What an acknowledged append was given.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Receipt {
    /// The journal sequence of the append, per table. The rows are in the table once its
    /// published sequence reaches this.
    pub sequence: u64,
    pub rows: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TableState {
    /// The table's committed sequence is being read and its journal checked.
    Recovering,
    Active,
    /// Recovery failed and is retried: `last_error` says why.
    Failed,
    /// The table's tasks stopped with the service.
    Closed,
}

/// One table's ingest at a moment.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TableStatus {
    pub table: TableId,
    pub state: TableState,
    /// The sequence of the last append written to the journal.
    pub accepted_sequence: u64,
    /// The highest sequence that a journal sync covers.
    pub durable_sequence: u64,
    /// The highest sequence committed to the table.
    pub published_sequence: u64,
    /// Rows acknowledged and not published yet.
    pub buffered_rows: u64,
    /// Bytes of encoded batches acknowledged and not published yet.
    pub buffered_bytes: u64,
    /// Bytes of encoded batches held in memory: appends that wait for the disk, and journaled
    /// frames kept for publication.
    pub memory_bytes: u64,
    /// Bytes of the table's journal segments.
    pub journal_bytes: u64,
    pub journal_segments: u64,
    /// The last failure of recovery, the journal or publication that has not been followed by
    /// a success.
    pub last_error: Option<String>,
    /// Whether stop pressure holds publication back.
    pub paused: bool,
    /// Whether hard pressure slows publication down to fewer, larger commits.
    pub throttled: bool,
    /// Whether publication is stopped at a frame that cannot be read or no longer fits the
    /// table, or because another writer moved the table's committed sequence.
    pub stalled: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Phase {
    Recovering,
    Ready,
    Failed(String),
    Closed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mode {
    Run,
    /// Publish what is buffered, then stop.
    Flush,
}

/// A journaled frame that is not published yet.
struct Entry {
    frame: FrameRef,
    /// The encoded batches, unless memory was short: then they are read back from the journal.
    payload: Option<Buffer>,
    since: Instant,
}

#[derive(Default)]
struct Shared {
    schema: Option<SchemaRef>,
    schema_read: Option<Instant>,
    accepted: u64,
    durable: u64,
    published: u64,
    queue: VecDeque<Entry>,
    buffered_rows: u64,
    buffered_bytes: u64,
    /// Bytes that the frames of `queue` take in the journal.
    unpublished_stored: u64,
    /// Payload bytes that `queue` holds in memory.
    retained_bytes: u64,
    /// Payload bytes of admitted appends that the writer has not finished.
    queued_bytes: u64,
    queued_stored: u64,
    journal_bytes: u64,
    journal_segments: u64,
    recovery_error: Option<String>,
    journal_error: Option<String>,
    publish_error: Option<String>,
    stalled: bool,
    backoff: Option<Duration>,
}

struct AppendRequest {
    payload: Buffer,
    rows: u32,
    arrived: Instant,
    reply: oneshot::Sender<Result<Receipt>>,
}

enum WriterMessage {
    Append(AppendRequest),
    /// Segments may have become deletable.
    Trim,
    /// Answer once everything sent before is written and synced.
    Drain(oneshot::Sender<()>),
    Stop,
}

pub(crate) struct Table {
    id: TableId,
    dir: PathBuf,
    ctx: Arc<Context>,
    shared: Mutex<Shared>,
    writer: mpsc::UnboundedSender<WriterMessage>,
    published: watch::Sender<u64>,
    /// Waiters are woken through `phase_changed`, in the order they came.
    phase: Mutex<Phase>,
    phase_changed: Notify,
    mode: watch::Sender<Mode>,
    /// Wakes the publisher when frames arrive.
    wake: Notify,
    supervisor: Mutex<Option<JoinHandle<()>>>,
    writer_task: Mutex<Option<JoinHandle<()>>>,
}

impl Table {
    /// Starts the table's tasks: recovery first, then the writer and the publisher.
    pub(crate) fn spawn(ctx: Arc<Context>, id: TableId, dir: PathBuf) -> Arc<Self> {
        let (writer, messages) = mpsc::unbounded_channel();
        let table = Arc::new(Self {
            id,
            dir,
            ctx,
            shared: Mutex::new(Shared::default()),
            writer,
            published: watch::Sender::new(0),
            phase: Mutex::new(Phase::Recovering),
            phase_changed: Notify::new(),
            mode: watch::Sender::new(Mode::Run),
            wake: Notify::new(),
            supervisor: Mutex::new(None),
            writer_task: Mutex::new(None),
        });
        let supervisor = tokio::spawn(InArea::new(Arc::clone(&table).run(messages), Area::Ingest));
        *lock(&table.supervisor) = Some(supervisor);
        table
    }

    pub(crate) fn id(&self) -> &TableId {
        &self.id
    }

    pub(crate) fn dir(&self) -> &PathBuf {
        &self.dir
    }

    fn shared(&self) -> MutexGuard<'_, Shared> {
        lock(&self.shared)
    }

    fn set_phase(&self, phase: Phase) {
        *lock(&self.phase) = phase;
        self.phase_changed.notify_waiters();
    }

    fn config(&self) -> &IngestConfig {
        &self.ctx.config
    }

    fn backoff(&self, failures: u32) -> Duration {
        let config = self.config();
        let doubled = config.retry_backoff_min.saturating_mul(
            1u32.checked_shl(failures.saturating_sub(1))
                .unwrap_or(u32::MAX),
        );
        doubled.min(config.retry_backoff_max)
    }

    async fn run(self: Arc<Self>, messages: mpsc::UnboundedReceiver<WriterMessage>) {
        let mut mode = self.mode.subscribe();
        let mut failures = 0;
        let journal = loop {
            if *mode.borrow_and_update() != Mode::Run {
                self.set_phase(Phase::Closed);
                return;
            }
            self.set_phase(Phase::Recovering);
            match self.recover().await {
                Ok(journal) => break journal,
                Err(error) => {
                    failures += 1;
                    let message = error.to_string();
                    log::warn!("ingest into {} cannot start: {message}", self.id);
                    self.shared().recovery_error = Some(message.clone());
                    self.set_phase(Phase::Failed(message));
                    tokio::select! {
                        biased;
                        _ = mode.changed() => {}
                        () = tokio::time::sleep(self.backoff(failures)) => {}
                    }
                }
            }
        };
        let writer = tokio::spawn(InArea::new(
            Arc::clone(&self).write_loop(journal, messages),
            Area::Ingest,
        ));
        *lock(&self.writer_task) = Some(writer);
        self.shared().recovery_error = None;
        self.set_phase(Phase::Ready);
        Publisher {
            table: &self,
            unconfirmed: None,
            failures: 0,
            last_commit: None,
            paused: false,
        }
        .run(mode)
        .await;
    }

    /// Reads where the table is and opens the journal above it.
    async fn recover(&self) -> Result<Journal> {
        let schema = self.ctx.sink.schema(&self.id).await?;
        let committed = self
            .ctx
            .sink
            .committed_sequence(&self.id)
            .await?
            .unwrap_or(0);
        let (fs, dir, segment_bytes) = (
            Arc::clone(&self.ctx.fs),
            self.dir.clone(),
            self.config().segment_bytes,
        );
        let opened = blocking(&self.ctx.fs, move || {
            Journal::open(fs, dir, segment_bytes, committed)
        })
        .await
        .ok_or_else(|| self.unavailable("the journal could not be opened"))?;
        let (mut journal, recovery) = opened?;
        if recovery.truncated_bytes > 0 {
            log::warn!(
                "the journal of {} ended in {} bytes of a torn write, which were cut ({} whole \
                 frames among them that no sync had covered)",
                self.id,
                recovery.truncated_bytes,
                recovery.discarded_frames
            );
        }
        let metrics = &self.ctx.metrics;
        Metrics::add(&metrics.torn_bytes_truncated, recovery.truncated_bytes);
        Metrics::add(&metrics.frames_replayed, recovery.frames.len() as u64);
        self.count(journal.take_counters());
        let now = Instant::now();
        let since = now.checked_sub(self.config().publish_age).unwrap_or(now);
        let mut shared = self.shared();
        shared.schema = Some(schema);
        shared.schema_read = Some(now);
        shared.accepted = journal.next_sequence().saturating_sub(1);
        shared.durable = journal.synced_through();
        shared.published = committed;
        shared.journal_bytes = journal.bytes();
        shared.journal_segments = journal.segment_count();
        shared.queue.clear();
        shared.buffered_rows = 0;
        shared.buffered_bytes = 0;
        shared.unpublished_stored = 0;
        shared.retained_bytes = 0;
        for frame in recovery.frames {
            shared.buffered_rows += u64::from(frame.rows);
            shared.buffered_bytes += u64::from(frame.payload_len);
            shared.unpublished_stored += frame.stored_bytes();
            shared.queue.push_back(Entry {
                frame,
                payload: None,
                since,
            });
        }
        drop(shared);
        self.published.send_replace(committed);
        Ok(journal)
    }

    fn count(&self, counters: Counters) {
        let metrics = &self.ctx.metrics;
        Metrics::add(&metrics.segments_created, counters.segments_created);
        Metrics::add(&metrics.segments_deleted, counters.segments_deleted);
        Metrics::add(&metrics.journal_syncs, counters.syncs);
        Metrics::add(&metrics.journal_bytes_written, counters.bytes_written);
    }

    fn unavailable(&self, message: impl Into<String>) -> IngestError {
        IngestError::Unavailable {
            table: self.id.clone(),
            message: message.into(),
        }
    }

    /// Waits for recovery. An error while it keeps failing.
    async fn ready(&self) -> Result<()> {
        loop {
            let changed = self.phase_changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            match &*lock(&self.phase) {
                Phase::Ready => return Ok(()),
                Phase::Failed(message) => return Err(self.unavailable(message.clone())),
                Phase::Closed => return Err(IngestError::Closed),
                Phase::Recovering => {}
            }
            changed.await;
        }
    }

    /// The table's schema as last read.
    pub(crate) async fn schema(&self) -> Result<SchemaRef> {
        self.ready().await?;
        self.shared()
            .schema
            .clone()
            .ok_or_else(|| self.unavailable("the table's schema is not read yet"))
    }

    async fn refresh_schema(&self) -> Result<SchemaRef> {
        let schema = self.ctx.sink.schema(&self.id).await?;
        let mut shared = self.shared();
        shared.schema = Some(Arc::clone(&schema));
        shared.schema_read = Some(Instant::now());
        Ok(schema)
    }

    /// The table's schema read again, if it is no longer `held`. A schema that was read within
    /// [`SCHEMA_RECHECK`] is taken to be the table's.
    pub(crate) async fn changed_schema(&self, held: &SchemaRef) -> Option<SchemaRef> {
        if self.schema_age().is_some_and(|age| age < SCHEMA_RECHECK) {
            return None;
        }
        let fresh = self.refresh_schema().await.ok()?;
        (fresh != *held).then_some(fresh)
    }

    fn schema_age(&self) -> Option<Duration> {
        self.shared().schema_read.map(|read| read.elapsed())
    }

    /// Journals the batches and returns once they are durable under the sync mode.
    pub(crate) async fn append(&self, batches: Vec<RecordBatch>) -> Result<Receipt> {
        if self.ctx.closing.load(Ordering::Acquire) {
            return Err(IngestError::Closed);
        }
        let schema = self.schema().await?;
        let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        if rows == 0 {
            return Ok(Receipt {
                sequence: self.shared().accepted,
                rows: 0,
            });
        }
        let Ok(frame_rows) = u32::try_from(rows) else {
            return Err(IngestError::TooLarge {
                bytes: rows as u64,
                limit: u64::from(u32::MAX),
            });
        };
        let (schema, batches) = self.fit(schema, &batches).await?;
        let payload = codec::encode(&schema, &batches).map_err(|error| IngestError::Schema {
            table: self.id.clone(),
            message: error.to_string(),
        })?;
        let bytes = payload.len() as u64;
        if bytes > self.config().max_append_bytes {
            return Err(IngestError::TooLarge {
                bytes,
                limit: self.config().max_append_bytes,
            });
        }
        self.admit(bytes)?;
        let (reply, receipt) = oneshot::channel();
        let request = AppendRequest {
            payload: Buffer::from_vec(payload),
            rows: frame_rows,
            arrived: Instant::now(),
            reply,
        };
        if self.writer.send(WriterMessage::Append(request)).is_err() {
            let mut shared = self.shared();
            shared.queued_bytes -= bytes;
            shared.queued_stored -= bytes + HEADER_LEN as u64;
            return Err(IngestError::Closed);
        }
        receipt.await.map_err(|_| IngestError::Closed)?
    }

    /// Fits the batches to the table's schema. When they do not fit a schema that was read a
    /// while ago, the table may have changed: its schema is read again before the append fails.
    async fn fit(
        &self,
        schema: SchemaRef,
        batches: &[RecordBatch],
    ) -> Result<(SchemaRef, Vec<RecordBatch>)> {
        let fit_all = |schema: &SchemaRef| -> Result<Vec<RecordBatch>, String> {
            batches
                .iter()
                .map(|batch| schema::fit(batch, schema, Unknown::Reject).map(|fitted| fitted.batch))
                .collect()
        };
        let mut message = match fit_all(&schema) {
            Ok(fitted) => return Ok((schema, fitted)),
            Err(message) => message,
        };
        if let Some(fresh) = self.changed_schema(&schema).await {
            match fit_all(&fresh) {
                Ok(fitted) => return Ok((fresh, fitted)),
                Err(fresh_message) => message = fresh_message,
            }
        }
        Metrics::add(&self.ctx.metrics.appends_rejected, 1);
        Err(IngestError::Schema {
            table: self.id.clone(),
            message,
        })
    }

    /// Reserves room for an append of `bytes`, or refuses it as busy.
    fn admit(&self, bytes: u64) -> Result<()> {
        let config = self.config();
        let stored = bytes + HEADER_LEN as u64;
        let paused = self.ctx.gate.pressure(&self.id) == Pressure::Stop;
        let mut shared = self.shared();
        let reason = if shared.unpublished_stored + shared.queued_stored + stored
            > config.max_journal_bytes
        {
            BusyReason::JournalFull
        } else if !paused
            && shared.publish_error.is_none()
            && shared
                .queue
                .front()
                .is_some_and(|oldest| oldest.since.elapsed() > config.publish_lag_bound())
        {
            BusyReason::Behind
        } else if shared.queued_bytes + bytes > config.max_buffered_bytes / 2 {
            BusyReason::MemoryFull
        } else {
            shared.queued_bytes += bytes;
            shared.queued_stored += stored;
            return Ok(());
        };
        let retry_after = match reason {
            BusyReason::MemoryFull => MEMORY_RETRY,
            BusyReason::JournalFull if paused => PAUSED_RETRY,
            BusyReason::JournalFull | BusyReason::Behind => shared
                .backoff
                .unwrap_or(config.publish_age.max(config.min_commit_interval))
                .max(MEMORY_RETRY),
        };
        drop(shared);
        Metrics::add(&self.ctx.metrics.appends_busy, 1);
        Err(IngestError::Busy {
            table: self.id.clone(),
            reason,
            retry_after,
        })
    }

    /// Waits until the table's published sequence reaches `sequence`.
    pub(crate) async fn wait_published(&self, sequence: u64) -> Result<()> {
        self.ready().await?;
        let accepted = self.shared().accepted;
        if sequence > accepted {
            return Err(IngestError::InvalidInput(format!(
                "sequence {sequence} of {} was never acknowledged: the last is {accepted}",
                self.id
            )));
        }
        let mut published = self.published.subscribe();
        loop {
            let phase_changed = self.phase_changed.notified();
            tokio::pin!(phase_changed);
            phase_changed.as_mut().enable();
            if *published.borrow_and_update() >= sequence {
                return Ok(());
            }
            if *lock(&self.phase) == Phase::Closed {
                return Err(IngestError::Closed);
            }
            tokio::select! {
                biased;
                changed = published.changed() => changed.map_err(|_| IngestError::Closed)?,
                () = &mut phase_changed => {}
            }
        }
    }

    pub(crate) fn status(&self) -> TableStatus {
        let pressure = self.ctx.gate.pressure(&self.id);
        let state = match &*lock(&self.phase) {
            Phase::Recovering => TableState::Recovering,
            Phase::Ready => TableState::Active,
            Phase::Failed(_) => TableState::Failed,
            Phase::Closed => TableState::Closed,
        };
        let shared = self.shared();
        TableStatus {
            table: self.id.clone(),
            state,
            accepted_sequence: shared.accepted,
            durable_sequence: shared.durable,
            published_sequence: shared.published,
            buffered_rows: shared.buffered_rows,
            buffered_bytes: shared.buffered_bytes,
            memory_bytes: shared.queued_bytes + shared.retained_bytes,
            journal_bytes: shared.journal_bytes,
            journal_segments: shared.journal_segments,
            last_error: shared
                .recovery_error
                .clone()
                .or_else(|| shared.journal_error.clone())
                .or_else(|| shared.publish_error.clone()),
            paused: pressure == Pressure::Stop,
            throttled: pressure == Pressure::Hard,
            stalled: shared.stalled,
        }
    }

    /// Publishes what is buffered, until `deadline`, then stops the table's tasks. What is not
    /// published stays in the journal for the next start.
    pub(crate) async fn shutdown(&self, deadline: Instant) {
        self.mode.send_replace(Mode::Flush);
        let supervisor = lock(&self.supervisor).take();
        if let Some(mut supervisor) = supervisor
            && tokio::time::timeout_at(deadline, &mut supervisor)
                .await
                .is_err()
        {
            supervisor.abort();
            let _ = supervisor.await;
        }
        self.stop_writer().await;
        self.set_phase(Phase::Closed);
    }

    /// Stops the table's tasks without publishing. The writer finishes the group it writes.
    pub(crate) async fn stop(&self) {
        self.abort_supervisor().await;
        self.stop_writer().await;
        self.set_phase(Phase::Closed);
    }

    async fn abort_supervisor(&self) {
        let supervisor = lock(&self.supervisor).take();
        if let Some(supervisor) = supervisor {
            supervisor.abort();
            let _ = supervisor.await;
        }
    }

    async fn stop_writer(&self) {
        let writer = lock(&self.writer_task).take();
        if let Some(writer) = writer {
            let _ = self.writer.send(WriterMessage::Stop);
            let _ = writer.await;
        }
    }

    /// Stops the table's tasks where they are, as a killed process would.
    pub(crate) fn abort(&self) -> Vec<JoinHandle<()>> {
        let tasks: Vec<JoinHandle<()>> = [
            lock(&self.supervisor).take(),
            lock(&self.writer_task).take(),
        ]
        .into_iter()
        .flatten()
        .collect();
        for task in &tasks {
            task.abort();
        }
        tasks
    }

    /// The writer: takes what is queued as one commit group, writes and syncs it on a blocking
    /// thread, then acknowledges every append of the group.
    async fn write_loop(
        self: Arc<Self>,
        journal: Journal,
        mut messages: mpsc::UnboundedReceiver<WriterMessage>,
    ) {
        let config = self.config();
        let interval = match config.sync {
            SyncMode::Interval(interval) => Some(interval),
            SyncMode::Group | SyncMode::Off => None,
        };
        let group_sync = config.sync == SyncMode::Group;
        let mut journal = journal;
        let mut sync_at: Option<Instant> = None;
        loop {
            let mut work = Work::default();
            tokio::select! {
                biased;
                message = messages.recv() => match message {
                    Some(message) => work.take(message),
                    None => return,
                },
                () = sleep_until(sync_at) => work.sync = true,
            }
            while !work.stop && work.bytes < config.max_group_bytes {
                match messages.try_recv() {
                    Ok(message) => work.take(message),
                    Err(_) => break,
                }
            }
            // Appends that never let the queue run empty must not hold the interval's sync off.
            if sync_at.is_some_and(|at| at <= Instant::now()) {
                work.sync = true;
            }
            let trim = work
                .trim
                .then(|| self.shared().published)
                .filter(|&published| journal.has_trimmable(published));
            if work.appends.is_empty() && !work.sync && trim.is_none() {
                continue;
            }
            let job = Job {
                frames: work
                    .appends
                    .iter()
                    .map(|request| (request.payload.clone(), request.rows))
                    .collect(),
                group_sync,
                sync: work.sync,
                trim,
            };
            let done = blocking(&self.ctx.fs, move || {
                let outcome = job.run(&mut journal);
                (journal, outcome)
            })
            .await;
            let Some((returned, outcome)) = done else {
                self.fail_writer(work);
                return;
            };
            journal = returned;
            if let Some(interval) = interval {
                sync_at = match sync_at {
                    Some(at) if !work.sync && outcome.pending => Some(at),
                    _ if outcome.pending => Some(Instant::now() + interval),
                    _ => None,
                };
            }
            let stop = work.stop;
            self.finish(work, outcome);
            if stop {
                return;
            }
        }
    }

    /// Records what a commit group did, and answers its appends.
    fn finish(&self, work: Work, outcome: Outcome) {
        let metrics = &self.ctx.metrics;
        self.count(outcome.counters);
        let retain_limit = self.config().max_buffered_bytes / 2;
        let mut replies = Vec::with_capacity(work.appends.len());
        let mut shared = self.shared();
        shared.queued_bytes -= work.bytes;
        shared.queued_stored -= work.bytes + (work.appends.len() * HEADER_LEN) as u64;
        match outcome.written {
            Some(Ok(frames)) => {
                Metrics::add(&metrics.commit_groups, 1);
                for (request, frame) in work.appends.into_iter().zip(frames) {
                    let bytes = u64::from(frame.payload_len);
                    let retain = shared.retained_bytes + bytes <= retain_limit;
                    if retain {
                        shared.retained_bytes += bytes;
                    }
                    shared.accepted = frame.sequence;
                    shared.buffered_rows += u64::from(frame.rows);
                    shared.buffered_bytes += bytes;
                    shared.unpublished_stored += frame.stored_bytes();
                    shared.queue.push_back(Entry {
                        frame,
                        payload: retain.then_some(request.payload),
                        since: request.arrived,
                    });
                    Metrics::add(&metrics.appends, 1);
                    Metrics::add(&metrics.rows_appended, u64::from(frame.rows));
                    Metrics::add(&metrics.bytes_appended, bytes);
                    replies.push((
                        request.reply,
                        Ok(Receipt {
                            sequence: frame.sequence,
                            rows: u64::from(frame.rows),
                        }),
                    ));
                }
            }
            Some(Err(message)) => {
                Metrics::add(&metrics.journal_errors, 1);
                Metrics::add(&metrics.appends_failed, work.appends.len() as u64);
                log::error!("the journal of {} failed: {message}", self.id);
                for request in work.appends {
                    replies.push((request.reply, Err(self.unavailable(message.clone()))));
                }
            }
            None => {}
        }
        if let Some(message) = &outcome.error {
            log::error!("the journal of {} failed: {message}", self.id);
        }
        shared.journal_error = outcome.error;
        shared.durable = shared.durable.max(outcome.synced_through);
        shared.journal_bytes = outcome.bytes;
        shared.journal_segments = outcome.segments;
        drop(shared);
        for (reply, result) in replies {
            let _ = reply.send(result);
        }
        self.wake.notify_one();
        for drained in work.drains {
            let _ = drained.send(());
        }
    }

    fn fail_writer(&self, work: Work) {
        let message = "the journal's writer stopped";
        self.shared().journal_error = Some(message.to_string());
        for request in work.appends {
            let _ = request.reply.send(Err(self.unavailable(message)));
        }
    }

    /// Takes the frames at the head of the queue for one publication: whole frames, at least
    /// one, up to `max_publish_bytes`. Returns them with the published sequence they follow.
    fn take_batch(&self) -> (u64, Vec<(FrameRef, Option<Buffer>)>) {
        let limit = self.config().max_publish_bytes;
        let shared = self.shared();
        let mut bytes = 0;
        let mut batch = Vec::new();
        for entry in &shared.queue {
            let frame_bytes = u64::from(entry.frame.payload_len);
            if !batch.is_empty() && bytes + frame_bytes > limit {
                break;
            }
            bytes += frame_bytes;
            batch.push((entry.frame, entry.payload.clone()));
        }
        (shared.published, batch)
    }

    /// Records that the table holds every frame through `through`.
    fn published_through(&self, through: u64) {
        let metrics = &self.ctx.metrics;
        let mut shared = self.shared();
        while let Some(entry) = shared.queue.front()
            && entry.frame.sequence <= through
        {
            let frame = entry.frame;
            let retained = entry.payload.is_some();
            shared.queue.pop_front();
            let bytes = u64::from(frame.payload_len);
            shared.buffered_rows -= u64::from(frame.rows);
            shared.buffered_bytes -= bytes;
            shared.unpublished_stored -= frame.stored_bytes();
            if retained {
                shared.retained_bytes -= bytes;
            }
            Metrics::add(&metrics.frames_published, 1);
            Metrics::add(&metrics.rows_published, u64::from(frame.rows));
            Metrics::add(&metrics.bytes_published, bytes);
        }
        shared.published = shared.published.max(through);
        shared.publish_error = None;
        shared.stalled = false;
        shared.backoff = None;
        let published = shared.published;
        drop(shared);
        Metrics::add(&metrics.publications, 1);
        self.published.send_replace(published);
        let _ = self.writer.send(WriterMessage::Trim);
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

async fn sleep_until(at: Option<Instant>) {
    match at {
        Some(at) => tokio::time::sleep_until(at).await,
        None => std::future::pending().await,
    }
}

/// What the writer took from its queue for one round.
#[derive(Default)]
struct Work {
    appends: Vec<AppendRequest>,
    /// Payload bytes of `appends`.
    bytes: u64,
    trim: bool,
    sync: bool,
    drains: Vec<oneshot::Sender<()>>,
    stop: bool,
}

impl Work {
    fn take(&mut self, message: WriterMessage) {
        match message {
            WriterMessage::Append(request) => {
                self.bytes += request.payload.len() as u64;
                self.appends.push(request);
            }
            WriterMessage::Trim => self.trim = true,
            WriterMessage::Drain(drained) => {
                self.sync = true;
                self.drains.push(drained);
            }
            WriterMessage::Stop => {
                self.sync = true;
                self.trim = true;
                self.stop = true;
            }
        }
    }
}

/// One round of journal work, run on a blocking thread.
struct Job {
    frames: Vec<(Buffer, u32)>,
    /// Sync the group before it is acknowledged.
    group_sync: bool,
    /// Sync whatever is written and not synced.
    sync: bool,
    trim: Option<u64>,
}

struct Outcome {
    /// The frames of the group, or why it was not written. `None` when there was no append.
    written: Option<Result<Vec<FrameRef>, String>>,
    /// A failure of the repair, the sync or the trim.
    error: Option<String>,
    synced_through: u64,
    /// Whether the journal still needs a sync or a repair.
    pending: bool,
    bytes: u64,
    segments: u64,
    counters: Counters,
}

impl Job {
    fn run(&self, journal: &mut Journal) -> Outcome {
        let mut error = None;
        if journal.is_poisoned()
            && let Err(repair) = journal.repair()
        {
            error = Some(format!(
                "the journal failed and could not be repaired: {repair}"
            ));
        }
        let written = (!self.frames.is_empty()).then(|| {
            if let Some(unrepaired) = &error {
                return Err(unrepaired.clone());
            }
            let frames: Vec<(&[u8], u32)> = self
                .frames
                .iter()
                .map(|(payload, rows)| (payload.as_slice(), *rows))
                .collect();
            journal
                .write_group(&frames, self.group_sync)
                .map_err(|e| e.to_string())
        });
        if let Some(Err(message)) = &written {
            error = Some(message.clone());
        }
        if self.sync
            && !journal.is_poisoned()
            && let Err(sync) = journal.sync()
        {
            error = Some(sync.to_string());
        }
        if let Some(committed) = self.trim
            && let Err(trim) = journal.trim(committed)
        {
            error = Some(trim.to_string());
        }
        Outcome {
            written,
            error,
            synced_through: journal.synced_through(),
            pending: journal.is_dirty() || journal.is_poisoned(),
            bytes: journal.bytes(),
            segments: journal.segment_count(),
            counters: journal.take_counters(),
        }
    }
}

/// Why a publication attempt failed.
enum PublishError {
    /// The engine failed. Whether the commit happened is not known until the table's committed
    /// sequence is read.
    Sink(IngestError),
    /// The frames cannot be read or fitted, or another writer moved the table: retrying alone
    /// does not help.
    Stalled(String),
}

enum Step {
    Idle,
    Wait(Instant),
    Ready,
}

/// The publisher of one table.
struct Publisher<'a> {
    table: &'a Arc<Table>,
    /// The `through` of an attempt that failed in the engine. Nothing is appended again until
    /// the table's committed sequence has been read: the attempt may have committed, or the
    /// table may no longer be where the publisher holds it to be.
    unconfirmed: Option<u64>,
    failures: u32,
    last_commit: Option<Instant>,
    paused: bool,
}

impl Publisher<'_> {
    async fn run(mut self, mut mode: watch::Receiver<Mode>) {
        let table = self.table;
        let config = table.config();
        let mut drained = false;
        loop {
            let flushing = *mode.borrow_and_update() == Mode::Flush;
            if flushing && !drained {
                let (drain, done) = oneshot::channel();
                if table.writer.send(WriterMessage::Drain(drain)).is_ok() {
                    let _ = done.await;
                }
                drained = true;
            }
            let pressure = table.ctx.gate.pressure(&table.id);
            match self.next_step(flushing, pressure == Pressure::Hard) {
                Step::Idle if flushing => return,
                Step::Idle => {
                    tokio::select! {
                        biased;
                        _ = mode.changed() => {}
                        () = table.wake.notified() => {}
                    }
                    continue;
                }
                Step::Wait(deadline) => {
                    tokio::select! {
                        biased;
                        _ = mode.changed() => {}
                        () = table.wake.notified() => {}
                        () = tokio::time::sleep_until(deadline) => {}
                    }
                    continue;
                }
                Step::Ready => {}
            }
            if pressure == Pressure::Stop {
                if !self.paused {
                    self.paused = true;
                    Metrics::add(&table.ctx.metrics.publish_pauses, 1);
                    log::info!("publication to {} is paused by stop pressure", table.id);
                }
                if flushing {
                    return;
                }
                tokio::select! {
                    biased;
                    _ = mode.changed() => {}
                    () = tokio::time::sleep(config.gate_poll_interval) => {}
                }
                continue;
            }
            if self.paused {
                self.paused = false;
                log::info!("publication to {} resumes", table.id);
            }
            if pressure == Pressure::Hard {
                Metrics::add(&table.ctx.metrics.publications_throttled, 1);
            }
            if let Some(last) = self.last_commit {
                tokio::time::sleep_until(last + config.min_commit_interval).await;
            }
            table.ctx.budget.acquire().await;
            self.last_commit = Some(Instant::now());
            let error = match self.publish().await {
                Ok(()) => {
                    self.failures = 0;
                    continue;
                }
                Err(error) => error,
            };
            self.failures += 1;
            let backoff = table.backoff(self.failures);
            let (message, stalled) = match error {
                PublishError::Sink(error) => (error.to_string(), false),
                PublishError::Stalled(message) => (message, true),
            };
            Metrics::add(&table.ctx.metrics.publish_failures, 1);
            log::warn!(
                "publication to {} failed, next attempt in {backoff:?}: {message}",
                table.id
            );
            {
                let mut shared = table.shared();
                shared.publish_error = Some(message);
                shared.stalled = stalled;
                shared.backoff = Some(backoff);
            }
            tokio::select! {
                biased;
                _ = mode.changed() => {}
                () = tokio::time::sleep(backoff) => {}
            }
        }
    }

    /// Whether the table is ready to publish. Throttled by hard pressure, it waits for
    /// `max_publish_bytes` or `throttled_publish_age` instead of the usual limits.
    fn next_step(&self, flushing: bool, throttled: bool) -> Step {
        let config = self.table.config();
        let shared = self.table.shared();
        let Some(oldest) = shared.queue.front() else {
            return Step::Idle;
        };
        let (rows, bytes, age) = if throttled {
            (
                u64::MAX,
                config.max_publish_bytes,
                config.throttled_publish_age.max(config.publish_age),
            )
        } else {
            (
                config.publish_rows,
                config.publish_bytes,
                config.publish_age,
            )
        };
        if flushing || shared.buffered_rows >= rows || shared.buffered_bytes >= bytes {
            return Step::Ready;
        }
        let deadline = oldest.since + age;
        if deadline <= Instant::now() {
            Step::Ready
        } else {
            Step::Wait(deadline)
        }
    }

    /// One publication: the frames at the head of the queue, as one commit.
    async fn publish(&mut self) -> Result<(), PublishError> {
        let table = self.table;
        if let Some(through) = self.unconfirmed {
            if self.confirm(through).await? {
                return Ok(());
            }
            table.refresh_schema().await.map_err(PublishError::Sink)?;
        } else if table
            .schema_age()
            .is_none_or(|age| age >= table.config().schema_max_age)
        {
            table.refresh_schema().await.map_err(PublishError::Sink)?;
        }
        let Some(schema) = table.shared().schema.clone() else {
            return Err(PublishError::Stalled(
                "the table's schema is not read".to_string(),
            ));
        };
        let (published, frames) = table.take_batch();
        let Some(through) = frames.last().map(|(frame, _)| frame.sequence) else {
            return Ok(());
        };
        // Sequences start at 1: a table that nothing was published to has none committed.
        let after = (published > 0).then_some(published);
        let (fs, dir, target) = (
            Arc::clone(&table.ctx.fs),
            table.dir.clone(),
            Arc::clone(&schema),
        );
        let materialized = blocking(&table.ctx.fs, move || {
            materialize(fs.as_ref(), &dir, &frames, &target)
        })
        .await
        .ok_or_else(|| PublishError::Stalled("the frames could not be read".to_string()))?;
        let (batches, read_back, dropped) = materialized.map_err(PublishError::Stalled)?;
        Metrics::add(&table.ctx.metrics.frames_read_back, read_back);
        Metrics::add(&table.ctx.metrics.columns_dropped, dropped);
        self.unconfirmed = Some(through);
        // The batches count toward the publication while it commits them, and go back to ingest
        // after. The commit's work counts toward the query that runs it, which frees what its
        // plan holds, and its planning toward no area.
        let bytes = batches.iter().map(RecordBatch::get_array_memory_size).sum();
        let _publishing = AreaHeld::adopt((), bytes, Area::Publication);
        let sink = &table.ctx.sink;
        InArea::outside(async {
            sink.append(&table.id, batches.clone(), after, through)
                .await
        })
        .await
        .map_err(PublishError::Sink)?;
        self.unconfirmed = None;
        table.published_through(through);
        Ok(())
    }

    /// Reads the table's committed sequence after an attempt through `through` failed. `true`
    /// when the attempt had committed after all, `false` when the table is where the publisher
    /// left it, and an error that stops publication when it is anywhere else.
    async fn confirm(&mut self, through: u64) -> Result<bool, PublishError> {
        let table = self.table;
        let committed = table
            .ctx
            .sink
            .committed_sequence(&table.id)
            .await
            .map_err(PublishError::Sink)?
            .unwrap_or(0);
        let published = table.shared().published;
        if committed == through {
            self.unconfirmed = None;
            Metrics::add(&table.ctx.metrics.publish_recovered, 1);
            table.published_through(through);
            return Ok(true);
        }
        if committed > published {
            return Err(PublishError::Stalled(format!(
                "the table's committed sequence is {committed}, which this journal did not \
                 commit (it published through {published} and last tried {through}): another \
                 ingest writer commits to the table"
            )));
        }
        if committed < published {
            return Err(PublishError::Stalled(format!(
                "the table's committed sequence went back to {committed} after this journal \
                 published through {published}: the table was rolled back or replaced. \
                 Restart ingest to publish what the journal still holds above it, or discard \
                 the table's journal"
            )));
        }
        self.unconfirmed = None;
        Ok(false)
    }
}

/// Decodes the frames of a publication, reading back the ones not held in memory, and fits
/// their batches to the table's schema as it is now. Returns the batches, how many frames were
/// read back and how many columns were left out.
fn materialize(
    fs: &dyn FileSystem,
    dir: &std::path::Path,
    frames: &[(FrameRef, Option<Buffer>)],
    schema: &SchemaRef,
) -> Result<(Vec<RecordBatch>, u64, u64), String> {
    let mut batches = Vec::new();
    let mut read_back = 0;
    let mut dropped = 0;
    for (frame, payload) in frames {
        let payload = match payload {
            Some(payload) => payload.clone(),
            None => {
                read_back += 1;
                Buffer::from_vec(
                    journal::read_payload(fs, dir, frame).map_err(|error| error.to_string())?,
                )
            }
        };
        let decoded = codec::decode(payload).map_err(|error| {
            format!(
                "the frame of sequence {} does not decode: {error}",
                frame.sequence
            )
        })?;
        for batch in decoded {
            let fitted = schema::fit(&batch, schema, Unknown::Drop).map_err(|message| {
                format!(
                    "the rows of sequence {} no longer fit the table: {message}",
                    frame.sequence
                )
            })?;
            dropped += fitted.dropped;
            batches.push(fitted.batch);
        }
    }
    let batches =
        codec::coalesce(schema, batches, COALESCE_BYTES).map_err(|error| error.to_string())?;
    Ok((batches, read_back, dropped))
}
