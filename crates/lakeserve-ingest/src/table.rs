//! One table's ingest: shared state, group-commit writer task, and exactly-once publisher task.

use std::collections::VecDeque;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use arrow::array::RecordBatch;
use arrow::buffer::Buffer;
use arrow::datatypes::SchemaRef;
use tokio::sync::{Notify, mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tokio::time::Instant;

use crate::codec;
use crate::config::IngestConfig;
use crate::error::{BusyReason, IngestError, Result};
use crate::journal::{self, Counters, FrameRef, HEADER_LEN, Journal};
use crate::metrics::Metrics;
use crate::schema::{self, Unknown};
use crate::sink::{IngestSink, Pressure, PublishGate, TableId};

const SCHEMA_RECHECK: Duration = Duration::from_secs(1);
const COALESCE_BYTES: usize = 32 << 20;
const MEMORY_RETRY: Duration = Duration::from_millis(100);
const PAUSED_RETRY: Duration = Duration::from_secs(5);
const OFFLOAD_BYTES: usize = 64 * 1024;

/// What every table of one ingest service shares.
pub(crate) struct Context {
    pub(crate) config: IngestConfig,
    pub(crate) sink: Arc<dyn IngestSink>,
    pub(crate) gate: Arc<dyn PublishGate>,
    pub(crate) metrics: Metrics,
    pub(crate) budget: CommitBudget,
    pub(crate) closing: AtomicBool,
}

/// Shared commit-rate budget across all tables.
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

/// Runs blocking file or CPU work off the async worker threads.
pub(crate) async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> T + Send + 'static,
) -> Option<T> {
    tokio::task::spawn_blocking(work)
        .await
        .inspect_err(|error| log::error!("an ingest blocking task failed: {error}"))
        .ok()
}

/// Receipt returned once an append is durably synced to the table's journal.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Receipt {
    pub sequence: u64,
    pub rows: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TableState {
    Recovering,
    Active,
    Failed,
    Closed,
}

/// One table's ingest status snapshot.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TableStatus {
    pub table: TableId,
    pub state: TableState,
    pub accepted_sequence: u64,
    pub durable_sequence: u64,
    pub published_sequence: u64,
    pub buffered_rows: u64,
    pub buffered_bytes: u64,
    pub memory_bytes: u64,
    pub journal_bytes: u64,
    pub journal_segments: u64,
    pub last_error: Option<String>,
    pub paused: bool,
    pub throttled: bool,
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
    Flush,
}

struct Entry {
    frame: FrameRef,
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
    unpublished_stored: u64,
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
    payload: Vec<u8>,
    rows: u32,
    arrived: Instant,
    reply: oneshot::Sender<Result<Receipt>>,
}

enum WriterMessage {
    Append(AppendRequest),
    Trim,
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
    phase: Mutex<Phase>,
    phase_changed: Notify,
    mode: watch::Sender<Mode>,
    wake: Notify,
    supervisor: Mutex<Option<JoinHandle<()>>>,
    writer_task: Mutex<Option<JoinHandle<()>>>,
}

impl Table {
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
        let supervisor = tokio::spawn(Arc::clone(&table).run(messages));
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
        let writer = tokio::spawn(Arc::clone(&self).write_loop(journal, messages));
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

    async fn recover(&self) -> Result<Journal> {
        let schema = self.ctx.sink.schema(&self.id).await?;
        let committed = self
            .ctx
            .sink
            .committed_sequence(&self.id)
            .await?
            .unwrap_or(0);
        let (dir, segment_bytes) = (self.dir.clone(), self.config().segment_bytes);
        let opened = blocking(move || Journal::open(dir, segment_bytes, committed))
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
        for frame in recovery.frames {
            shared.buffered_rows += u64::from(frame.rows);
            shared.buffered_bytes += u64::from(frame.payload_len);
            shared.unpublished_stored += frame.stored_bytes();
            shared.queue.push_back(Entry { frame, since });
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

    /// Validates, fits, encodes, journals and syncs `batches`.
    pub(crate) async fn append(&self, batches: Vec<RecordBatch>) -> Result<Receipt> {
        if self.ctx.closing.load(Ordering::Acquire) {
            return Err(IngestError::Closed);
        }
        let schema = self.schema().await?;
        // Validate schema even for 0-row batches so invalid column names/types are never silently
        // accepted.
        let (schema, batches) = self.fit(schema, batches).await?;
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
        let array_bytes: usize = batches.iter().map(RecordBatch::get_array_memory_size).sum();
        let payload = if array_bytes >= OFFLOAD_BYTES {
            blocking(move || codec::encode(&schema, &batches))
                .await
                .ok_or(IngestError::Closed)?
        } else {
            codec::encode(&schema, &batches)
        }
        .map_err(|error| IngestError::Schema {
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
            payload,
            rows: frame_rows,
            arrived: Instant::now(),
            reply,
        };
        if self.writer.send(WriterMessage::Append(request)).is_err() {
            let mut shared = self.shared();
            shared.queued_bytes = shared.queued_bytes.saturating_sub(bytes);
            shared.queued_stored = shared
                .queued_stored
                .saturating_sub(bytes + HEADER_LEN as u64);
            return Err(IngestError::Closed);
        }
        receipt.await.map_err(|_| IngestError::Closed)?
    }

    async fn fit(
        &self,
        schema: SchemaRef,
        batches: Vec<RecordBatch>,
    ) -> Result<(SchemaRef, Vec<RecordBatch>)> {
        if batches.is_empty() {
            return Ok((schema, batches));
        }
        let fit_all = |schema: &SchemaRef,
                       batches: &[RecordBatch]|
         -> Result<Vec<RecordBatch>, String> {
            batches
                .iter()
                .map(|batch| schema::fit(batch, schema, Unknown::Reject).map(|fitted| fitted.batch))
                .collect()
        };
        let mut message = match fit_all(&schema, &batches) {
            Ok(fitted) => return Ok((schema, fitted)),
            Err(message) => message,
        };
        if let Some(fresh) = self.changed_schema(&schema).await {
            match fit_all(&fresh, &batches) {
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

    fn admit(&self, bytes: u64) -> Result<()> {
        let config = self.config();
        let stored = bytes + HEADER_LEN as u64;
        let paused = self.ctx.gate.pressure(&self.id) == Pressure::Stop;
        let mut shared = self.shared();
        if shared.stalled {
            let detail = shared
                .publish_error
                .clone()
                .unwrap_or_else(|| "publication is stalled".to_string());
            return Err(self.unavailable(format!("publication to the table is stalled: {detail}")));
        }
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
        } else if shared.queued_bytes + bytes > config.max_buffered_bytes {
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
            memory_bytes: shared.queued_bytes,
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

    pub(crate) async fn stop(&self) {
        let supervisor = lock(&self.supervisor).take();
        if let Some(supervisor) = supervisor {
            supervisor.abort();
            let _ = supervisor.await;
        }
        self.stop_writer().await;
        self.set_phase(Phase::Closed);
    }

    async fn stop_writer(&self) {
        let writer = lock(&self.writer_task).take();
        if let Some(writer) = writer {
            let _ = self.writer.send(WriterMessage::Stop);
            let _ = writer.await;
        }
    }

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

    async fn write_loop(
        self: Arc<Self>,
        mut journal: Journal,
        mut messages: mpsc::UnboundedReceiver<WriterMessage>,
    ) {
        let max_group_bytes = self.config().max_group_bytes;
        loop {
            let Some(first) = messages.recv().await else {
                return;
            };
            let mut work = Work::default();
            work.take(first);
            while !work.stop && work.bytes < max_group_bytes {
                match messages.try_recv() {
                    Ok(message) => work.take(message),
                    Err(_) => break,
                }
            }
            let trim = work
                .trim
                .then(|| self.shared().published)
                .filter(|&published| journal.has_trimmable(published));
            if work.appends.is_empty() && trim.is_none() && work.drains.is_empty() && !work.stop {
                continue;
            }
            let frames: Vec<(Vec<u8>, u32)> = work
                .appends
                .iter_mut()
                .map(|req| (std::mem::take(&mut req.payload), req.rows))
                .collect();
            let done = blocking(move || {
                let outcome = run_writer_job(&mut journal, &frames, trim);
                (journal, outcome)
            })
            .await;
            let Some((returned, outcome)) = done else {
                self.fail_writer(work);
                return;
            };
            journal = returned;
            let stop = work.stop;
            self.finish(work, outcome);
            if stop {
                return;
            }
        }
    }

    fn finish(&self, work: Work, outcome: Outcome) {
        let metrics = &self.ctx.metrics;
        self.count(outcome.counters);
        let mut replies = Vec::with_capacity(work.appends.len());
        let mut shared = self.shared();
        shared.queued_bytes = shared.queued_bytes.saturating_sub(work.bytes);
        shared.queued_stored = shared
            .queued_stored
            .saturating_sub(work.bytes + (work.appends.len() * HEADER_LEN) as u64);
        match outcome.written {
            Some(Ok(frames)) => {
                Metrics::add(&metrics.commit_groups, 1);
                for (request, frame) in work.appends.into_iter().zip(frames) {
                    let bytes = u64::from(frame.payload_len);
                    shared.accepted = frame.sequence;
                    shared.buffered_rows += u64::from(frame.rows);
                    shared.buffered_bytes += bytes;
                    shared.unpublished_stored += frame.stored_bytes();
                    shared.queue.push_back(Entry {
                        frame,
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
        {
            let mut shared = self.shared();
            shared.queued_bytes = shared.queued_bytes.saturating_sub(work.bytes);
            shared.queued_stored = shared
                .queued_stored
                .saturating_sub(work.bytes + (work.appends.len() * HEADER_LEN) as u64);
            shared.journal_error = Some(message.to_string());
        }
        for request in work.appends {
            let _ = request.reply.send(Err(self.unavailable(message)));
        }
        for drained in work.drains {
            let _ = drained.send(());
        }
    }

    fn take_batch(&self) -> (u64, Vec<FrameRef>) {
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
            batch.push(entry.frame);
        }
        (shared.published, batch)
    }

    fn published_through(&self, through: u64) {
        let metrics = &self.ctx.metrics;
        let mut shared = self.shared();
        while let Some(entry) = shared.queue.front()
            && entry.frame.sequence <= through
        {
            let frame = entry.frame;
            shared.queue.pop_front();
            let bytes = u64::from(frame.payload_len);
            shared.buffered_rows -= u64::from(frame.rows);
            shared.buffered_bytes -= bytes;
            shared.unpublished_stored -= frame.stored_bytes();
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

#[derive(Default)]
struct Work {
    appends: Vec<AppendRequest>,
    bytes: u64,
    trim: bool,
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
            WriterMessage::Drain(drained) => self.drains.push(drained),
            WriterMessage::Stop => {
                self.trim = true;
                self.stop = true;
            }
        }
    }
}

struct Outcome {
    written: Option<Result<Vec<FrameRef>, String>>,
    error: Option<String>,
    synced_through: u64,
    bytes: u64,
    segments: u64,
    counters: Counters,
}

fn run_writer_job(journal: &mut Journal, frames: &[(Vec<u8>, u32)], trim: Option<u64>) -> Outcome {
    let mut error = None;
    if journal.is_poisoned()
        && let Err(repair) = journal.repair()
    {
        error = Some(format!(
            "the journal failed and could not be repaired: {repair}"
        ));
    }
    let written = (!frames.is_empty()).then(|| {
        if let Some(unrepaired) = &error {
            return Err(unrepaired.clone());
        }
        let slices: Vec<(&[u8], u32)> = frames
            .iter()
            .map(|(payload, rows)| (payload.as_slice(), *rows))
            .collect();
        journal.write_group(&slices).map_err(|e| e.to_string())
    });
    if let Some(Err(message)) = &written {
        error = Some(message.clone());
    }
    if let Some(committed) = trim
        && let Err(trim_err) = journal.trim(committed)
    {
        error = Some(trim_err.to_string());
    }
    Outcome {
        written,
        error,
        synced_through: journal.synced_through(),
        bytes: journal.bytes(),
        segments: journal.segment_count(),
        counters: journal.take_counters(),
    }
}

enum PublishError {
    Sink(IngestError),
    Stalled(String),
}

enum Step {
    Idle,
    Wait(Instant),
    Ready,
}

struct Publisher<'a> {
    table: &'a Arc<Table>,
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
            // Skip rate-limiting sleeps during shutdown flush so buffered rows commit before the
            // shutdown timeout expires.
            if !flushing {
                if let Some(last) = self.last_commit {
                    tokio::time::sleep_until(last + config.min_commit_interval).await;
                }
                table.ctx.budget.acquire().await;
            }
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
        let Some(through) = frames.last().map(|frame| frame.sequence) else {
            return Ok(());
        };
        let after = (published > 0).then_some(published);
        let (dir, target) = (table.dir.clone(), Arc::clone(&schema));
        let materialized = blocking(move || materialize(&dir, &frames, &target))
            .await
            .ok_or_else(|| PublishError::Stalled("the frames could not be read".to_string()))?;
        let (batches, read_back, dropped) = materialized.map_err(PublishError::Stalled)?;
        Metrics::add(&table.ctx.metrics.frames_read_back, read_back);
        Metrics::add(&table.ctx.metrics.columns_dropped, dropped);
        self.unconfirmed = Some(through);
        table
            .ctx
            .sink
            .append(&table.id, batches, after, through)
            .await
            .map_err(PublishError::Sink)?;
        self.unconfirmed = None;
        table.published_through(through);
        Ok(())
    }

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

fn materialize(
    dir: &std::path::Path,
    frames: &[FrameRef],
    schema: &SchemaRef,
) -> Result<(Vec<RecordBatch>, u64, u64), String> {
    let mut batches = Vec::new();
    let mut read_back = 0;
    let mut dropped = 0;
    for frame in frames {
        read_back += 1;
        let payload =
            Buffer::from_vec(journal::read_payload(dir, frame).map_err(|error| error.to_string())?);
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
