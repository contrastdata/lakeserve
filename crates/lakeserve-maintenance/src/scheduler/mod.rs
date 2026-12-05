//! The background scheduler: when to read each table's state, which table goes next, and what
//! happens after an action ends.
//!
//! One task, the driver, owns every decision. It keeps a cell per table (estimates, debt,
//! failures, the time the table is next due) and spawns one job per table at a time, under a
//! global limit. A job reads the table's state, asks the policy, and runs the most urgent
//! action. When it ends the table is due again at once, so a table is worked until the policy
//! has nothing left; tables take turns, the ones under the most pressure first.
//!
//! A table becomes due when commits reported through [`Scheduler::notify_commit`] use up the
//! headroom its last assessment left, at the periodic sweep when it has reported commits or
//! has not been looked at for a while, and after a failure's backoff. Nothing is persisted:
//! every table is read once at start.

mod pressure;
mod status;

#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use lakeserve_memory::{Area, InArea};
pub use pressure::{PressureHandle, PressureWatch};
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
pub use status::{
    Metrics, MetricsSnapshot, Phase, RunRecord, RunResult, Status, TableCounters, TableStatus,
};
use tokio::sync::{Notify, watch};
use tokio::task::{Id, JoinError, JoinHandle, JoinSet};
use tokio::time::Instant;

use crate::action::Outcome;
use crate::backend::{Clock, MaintenanceBackend};
use crate::config::{MaintenanceConfig, SchedulerConfig};
use crate::error::{MaintenanceError, Result};
use crate::policy::{Assessment, Debt, Headroom, PlanKey, Planned, Policy, Pressure};
use crate::table::TableId;

/// Appends reported since the scheduler last started reading the table.
#[derive(Debug, Clone, Copy, Default)]
struct Pending {
    commits: u64,
    files: u64,
    bytes: u64,
}

/// An action key set aside after it committed without progress.
#[derive(Debug, Clone)]
struct Block {
    key: PlanKey,
    until: Instant,
    strikes: u32,
    /// Whether the table was made due for the end of this block.
    released: bool,
}

struct Cell {
    pressure: watch::Sender<Pressure>,
    /// Whether the backend lists the table. Other cells only carry a pressure watch.
    listed: bool,
    running: bool,
    due_at: Option<Instant>,
    backoff_until: Option<Instant>,
    pending: Pending,
    headroom: Headroom,
    last_started: Option<Instant>,
    checked_at_ms: Option<i64>,
    debt: Option<Debt>,
    failures: u32,
    conflicts: u32,
    blocked: Vec<Block>,
    last_error: Option<String>,
    runs: VecDeque<RunRecord>,
    counters: TableCounters,
}

impl Default for Cell {
    fn default() -> Self {
        Self {
            pressure: watch::Sender::new(Pressure::None),
            listed: false,
            running: false,
            due_at: None,
            backoff_until: None,
            pending: Pending::default(),
            headroom: Headroom { files: 1, bytes: 1 },
            last_started: None,
            checked_at_ms: None,
            debt: None,
            failures: 0,
            conflicts: 0,
            blocked: Vec::new(),
            last_error: None,
            runs: VecDeque::new(),
            counters: TableCounters::default(),
        }
    }
}

impl Cell {
    /// Makes the table due at `at`, or keeps an earlier time. A backoff is never cut short.
    fn request(&mut self, at: Instant) {
        let at = self.due_at.map_or(at, |due| due.min(at));
        self.due_at = Some(self.backoff_until.map_or(at, |until| until.max(at)));
    }

    fn over_headroom(&self) -> bool {
        self.pending.files >= self.headroom.files || self.pending.bytes >= self.headroom.bytes
    }

    fn phase(&self, now: Instant) -> Phase {
        if self.running {
            Phase::Running
        } else if self.backoff_until.is_some_and(|until| until > now) {
            Phase::Backoff
        } else if self.due_at.is_some_and(|due| due <= now)
            || self
                .blocked
                .iter()
                .any(|block| !block.released && block.until <= now)
        {
            Phase::Queued
        } else {
            Phase::Idle
        }
    }
}

pub(crate) struct Shared {
    tables: Mutex<BTreeMap<TableId, Cell>>,
    wake: Notify,
    metrics: Metrics,
    refresh: AtomicBool,
    stopped: AtomicBool,
    min_check_interval: Duration,
}

impl Shared {
    fn lock(&self) -> MutexGuard<'_, BTreeMap<TableId, Cell>> {
        self.tables.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Publishes an assessment as soon as it is made, before any action runs, so that
    /// pressure does not wait for a long rewrite to end.
    /// Pressure is hard only while what relieves it is not set aside (see
    /// [`Assessment::pressure_unless`]).
    fn assessed(&self, table: &TableId, assessment: &Assessment, blocked: &[PlanKey], now_ms: i64) {
        let mut tables = self.lock();
        let Some(cell) = tables.get_mut(table).filter(|cell| cell.listed) else {
            return;
        };
        cell.debt = Some(assessment.debt);
        cell.headroom = assessment.headroom;
        cell.checked_at_ms = Some(now_ms);
        let now = assessment.pressure_unless(|key| blocked.contains(key));
        let raised = cell
            .pressure
            .send_if_modified(|pressure| std::mem::replace(pressure, now) != now)
            && now == Pressure::Hard;
        if raised {
            Metrics::add(&self.metrics.hard_pressure_raised, 1);
        }
    }
}

struct Control {
    stop: watch::Sender<bool>,
    driver: Mutex<Option<JoinHandle<()>>>,
}

/// The running scheduler. Clones share it; it stops at [`Scheduler::shutdown`] or when the
/// last clone is dropped.
#[derive(Clone)]
pub struct Scheduler {
    shared: Arc<Shared>,
    control: Arc<Control>,
}

impl Scheduler {
    /// Starts the scheduler on the current tokio runtime. It lists the backend's tables and
    /// reads each one's state right away.
    pub fn start(
        backend: Arc<dyn MaintenanceBackend>,
        config: MaintenanceConfig,
        clock: Arc<dyn Clock>,
    ) -> Result<Self> {
        config.validate()?;
        let policy = Arc::new(Policy::new(config.policy)?);
        let shared = Arc::new(Shared {
            tables: Mutex::new(BTreeMap::new()),
            wake: Notify::new(),
            metrics: Metrics::default(),
            refresh: AtomicBool::new(false),
            stopped: AtomicBool::new(false),
            min_check_interval: config.scheduler.min_check_interval,
        });
        let (stop, stopping) = watch::channel(false);
        let rng = match config.scheduler.jitter_seed {
            Some(seed) => StdRng::seed_from_u64(seed),
            None => StdRng::from_rng(&mut rand::rng()),
        };
        let driver = Driver {
            shared: shared.clone(),
            backend,
            policy,
            clock,
            config: config.scheduler,
            jobs: JoinSet::new(),
            job_tables: HashMap::new(),
            running: 0,
            listing: false,
            next_sweep: Instant::now(),
            rng,
        };
        let driver = tokio::spawn(InArea::new(driver.run(stopping), Area::Maintenance));
        Ok(Self {
            shared,
            control: Arc::new(Control {
                stop,
                driver: Mutex::new(Some(driver)),
            }),
        })
    }

    /// Reports an append the server committed: `files` data files of `bytes` in total. Cheap
    /// and never blocks on maintenance. The table's state is read once these estimates use
    /// up the headroom of its last assessment.
    pub fn notify_commit(&self, table: &TableId, files: u64, bytes: u64) {
        if self.shared.stopped.load(Ordering::Relaxed) {
            return;
        }
        let metrics = &self.shared.metrics;
        Metrics::add(&metrics.notified_commits, 1);
        Metrics::add(&metrics.notified_files, files);
        Metrics::add(&metrics.notified_bytes, bytes);
        let mut tables = self.shared.lock();
        let Some(cell) = tables.get_mut(table).filter(|cell| cell.listed) else {
            return;
        };
        cell.pending.commits += 1;
        cell.pending.files = cell.pending.files.saturating_add(files);
        cell.pending.bytes = cell.pending.bytes.saturating_add(bytes);
        cell.counters.notified_commits += 1;
        cell.counters.notified_files = cell.counters.notified_files.saturating_add(files);
        cell.counters.notified_bytes = cell.counters.notified_bytes.saturating_add(bytes);
        if !cell.running && cell.due_at.is_none() && cell.over_headroom() {
            let now = Instant::now();
            let earliest = cell
                .last_started
                .map_or(now, |started| started + self.shared.min_check_interval);
            cell.request(earliest.max(now));
            drop(tables);
            self.shared.wake.notify_one();
        }
    }

    /// Asks for a look at a table now, for a change the scheduler was not told about. A
    /// table the scheduler does not know makes it list the backend's tables again.
    pub fn request_check(&self, table: &TableId) {
        if self.shared.stopped.load(Ordering::Relaxed) {
            return;
        }
        {
            let mut tables = self.shared.lock();
            match tables.get_mut(table).filter(|cell| cell.listed) {
                Some(cell) => cell.request(Instant::now()),
                None => self.shared.refresh.store(true, Ordering::Relaxed),
            }
        }
        self.shared.wake.notify_one();
    }

    /// The handle ingest reads pressure through.
    pub fn pressure(&self) -> PressureHandle {
        PressureHandle {
            shared: self.shared.clone(),
        }
    }

    /// Every maintained table's tiers, debt, pressure, latest runs and counters.
    pub fn status(&self) -> Status {
        let now = Instant::now();
        let tables = self.shared.lock();
        let mut status = Status {
            running: 0,
            tables: Vec::new(),
        };
        for (table, cell) in tables.iter().filter(|(_, cell)| cell.listed) {
            status.running += usize::from(cell.running);
            status.tables.push(TableStatus {
                table: table.clone(),
                pressure: *cell.pressure.borrow(),
                phase: cell.phase(now),
                debt: cell.debt,
                checked_at_ms: cell.checked_at_ms,
                consecutive_failures: cell.failures,
                last_error: cell.last_error.clone(),
                blocked: cell
                    .blocked
                    .iter()
                    .filter(|block| block.until > now)
                    .map(|block| block.key.clone())
                    .collect(),
                recent_runs: cell.runs.iter().cloned().collect(),
                counters: cell.counters,
            });
        }
        status
    }

    pub fn metrics(&self) -> MetricsSnapshot {
        self.shared.metrics.snapshot()
    }

    /// Stops the scheduler: no new work starts, running actions get
    /// [`SchedulerConfig::shutdown_grace`] to finish and are then cancelled. Every table's
    /// pressure reads none afterwards, so a final publication is not held back.
    pub async fn shutdown(&self) {
        self.shared.stopped.store(true, Ordering::Relaxed);
        let _ = self.control.stop.send(true);
        let driver = self
            .control
            .driver
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(driver) = driver {
            let _ = driver.await;
        }
    }
}

struct Run {
    planned: Planned,
    started_at_ms: i64,
    duration: Duration,
    result: Result<Outcome>,
}

enum TableResult {
    ReadFailed(MaintenanceError),
    /// The policy had nothing to run that is not set aside.
    Idle,
    Ran(Box<Run>),
}

enum JobOutput {
    Listed(Result<Vec<TableId>>),
    Table(TableResult),
}

async fn table_job(
    backend: Arc<dyn MaintenanceBackend>,
    policy: Arc<Policy>,
    clock: Arc<dyn Clock>,
    shared: Arc<Shared>,
    table: TableId,
    blocked: Vec<PlanKey>,
) -> JobOutput {
    Metrics::add(&shared.metrics.state_reads, 1);
    let state = match backend.table_state(&table).await {
        Ok(state) => state,
        Err(error) => return JobOutput::Table(TableResult::ReadFailed(error)),
    };
    let started_at_ms = clock.now_ms();
    let assessment = policy.assess(&state, started_at_ms);
    drop(state);
    shared.assessed(&table, &assessment, &blocked, started_at_ms);
    let Some(planned) = assessment.next(|key| blocked.contains(key)).cloned() else {
        return JobOutput::Table(TableResult::Idle);
    };
    Metrics::add(&shared.metrics.actions_started, 1);
    let started = Instant::now();
    let result = backend.run(&table, &planned.action).await;
    JobOutput::Table(TableResult::Ran(Box::new(Run {
        planned,
        started_at_ms,
        duration: started.elapsed(),
        result,
    })))
}

struct Driver {
    shared: Arc<Shared>,
    backend: Arc<dyn MaintenanceBackend>,
    policy: Arc<Policy>,
    clock: Arc<dyn Clock>,
    config: SchedulerConfig,
    jobs: JoinSet<JobOutput>,
    /// The table each running table job works on. The listing job has no entry.
    job_tables: HashMap<Id, TableId>,
    running: usize,
    listing: bool,
    next_sweep: Instant,
    rng: StdRng,
}

impl Driver {
    async fn run(mut self, mut stopping: watch::Receiver<bool>) {
        loop {
            let now = Instant::now();
            if now >= self.next_sweep || self.shared.refresh.swap(false, Ordering::Relaxed) {
                self.sweep(now);
            }
            self.dispatch(now);
            let deadline = self.next_deadline(now);
            tokio::select! {
                biased;
                _ = stopping.changed() => break,
                Some(joined) = self.jobs.join_next_with_id() => self.finished(joined),
                _ = self.shared.wake.notified() => {}
                _ = tokio::time::sleep_until(deadline) => {}
            }
        }
        self.stop().await;
    }

    /// Lists the backend's tables again and makes due every table that reported commits or
    /// has not been looked at for the idle interval.
    fn sweep(&mut self, now: Instant) {
        self.next_sweep = now + self.config.sweep_interval;
        if !self.listing {
            self.listing = true;
            let backend = self.backend.clone();
            self.jobs.spawn(InArea::new(
                async move { JobOutput::Listed(backend.tables().await) },
                Area::Maintenance,
            ));
        }
        let idle = self.config.idle_recheck_interval;
        for cell in self.shared.lock().values_mut() {
            let stale = cell
                .last_started
                .is_none_or(|started| now >= started + idle);
            if cell.listed && !cell.running && (cell.pending.commits > 0 || stale) {
                cell.request(now);
            }
        }
    }

    /// Starts jobs for due tables while slots are free: tables never assessed first, then
    /// the highest pressure, then the table that has been due longest.
    fn dispatch(&mut self, now: Instant) {
        let mut tables = self.shared.lock();
        let mut due = Vec::new();
        for (table, cell) in tables.iter_mut() {
            if !cell.listed || cell.running {
                continue;
            }
            for block in &mut cell.blocked {
                if !block.released && block.until <= now {
                    block.released = true;
                    cell.due_at = Some(cell.due_at.map_or(now, |due| due.min(now)));
                }
            }
            if let Some(at) = cell.due_at.filter(|at| *at <= now) {
                let pressure = std::cmp::Reverse(*cell.pressure.borrow());
                due.push((cell.checked_at_ms.is_some(), pressure, at, table.clone()));
            }
        }
        due.sort();
        let free = self.config.max_concurrent_jobs.saturating_sub(self.running);
        for (_, _, _, table) in due.into_iter().take(free) {
            let Some(cell) = tables.get_mut(&table) else {
                continue;
            };
            cell.running = true;
            cell.due_at = None;
            cell.backoff_until = None;
            cell.pending = Pending::default();
            cell.last_started = Some(now);
            cell.counters.state_reads += 1;
            let blocked = cell
                .blocked
                .iter()
                .filter(|block| block.until > now)
                .map(|block| block.key.clone())
                .collect();
            let job = table_job(
                self.backend.clone(),
                self.policy.clone(),
                self.clock.clone(),
                self.shared.clone(),
                table.clone(),
                blocked,
            );
            let id = self.jobs.spawn(InArea::new(job, Area::Maintenance)).id();
            self.job_tables.insert(id, table);
            self.running += 1;
        }
    }

    /// The next time something becomes due without an event: the sweep, a backoff's end, a
    /// set-aside key's release.
    fn next_deadline(&self, now: Instant) -> Instant {
        let mut deadline = self.next_sweep;
        for cell in self.shared.lock().values() {
            if !cell.listed || cell.running {
                continue;
            }
            let releases = cell
                .blocked
                .iter()
                .filter(|block| !block.released)
                .map(|block| block.until);
            for at in cell.due_at.into_iter().chain(releases) {
                if at > now {
                    deadline = deadline.min(at);
                }
            }
        }
        deadline
    }

    fn backoff(&mut self, failures: u32) -> Duration {
        let doublings = failures.saturating_sub(1).min(32);
        let full = self
            .config
            .backoff_base
            .saturating_mul(1u32.checked_shl(doublings).unwrap_or(u32::MAX))
            .min(self.config.backoff_max);
        let half = full / 2;
        let jitter_nanos = u64::try_from(half.as_nanos()).unwrap_or(u64::MAX);
        half + Duration::from_nanos(self.rng.random_range(0..=jitter_nanos))
    }

    fn finished(&mut self, joined: std::result::Result<(Id, JobOutput), JoinError>) {
        let now = Instant::now();
        let (id, output) = match joined {
            Ok((id, output)) => (id, Some(output)),
            Err(error) => (error.id(), None),
        };
        let table = self.job_tables.remove(&id);
        match (table, output) {
            (None, Some(JobOutput::Listed(listed))) => {
                self.listing = false;
                self.listed(listed, now);
            }
            (None, _) => self.listing = false,
            (Some(table), output) => {
                self.running = self.running.saturating_sub(1);
                let result = match output {
                    Some(JobOutput::Table(result)) => result,
                    _ => TableResult::ReadFailed(MaintenanceError::backend(
                        "the maintenance job ended without a result",
                    )),
                };
                self.table_finished(&table, result, now);
            }
        }
    }

    fn listed(&mut self, listed: Result<Vec<TableId>>, now: Instant) {
        let listed = match listed {
            Ok(listed) => listed,
            Err(error) => {
                Metrics::add(&self.shared.metrics.table_list_failures, 1);
                log::warn!("maintenance could not list its tables: {error}");
                return;
            }
        };
        let mut tables = self.shared.lock();
        for cell in tables.values_mut() {
            cell.listed = false;
        }
        for table in listed {
            let cell = tables.entry(table).or_default();
            cell.listed = true;
            if cell.last_started.is_none() && !cell.running {
                cell.request(now);
            }
        }
        tables.retain(|_, cell| {
            if cell.listed {
                return true;
            }
            let pressure = std::mem::take(&mut cell.pressure);
            pressure.send_if_modified(|pressure| {
                std::mem::replace(pressure, Pressure::None) != Pressure::None
            });
            *cell = Cell {
                pressure,
                running: cell.running,
                ..Cell::default()
            };
            cell.running || cell.pressure.receiver_count() > 0
        });
    }

    fn table_finished(&mut self, table: &TableId, result: TableResult, now: Instant) {
        let shared = self.shared.clone();
        let metrics = &shared.metrics;
        let mut tables = shared.lock();
        let Some(cell) = tables.get_mut(table) else {
            return;
        };
        cell.running = false;
        if !cell.listed {
            return;
        }
        match result {
            TableResult::ReadFailed(error) => {
                Metrics::add(&metrics.state_read_failures, 1);
                log::warn!("maintenance could not read {table}: {error}");
                self.failed(cell, error.to_string(), now);
            }
            TableResult::Idle => {
                cell.failures = 0;
                cell.conflicts = 0;
                cell.last_error = None;
                cell.blocked.retain(|block| block.until > now);
                if cell.over_headroom() {
                    cell.request(now + self.config.min_check_interval);
                }
            }
            TableResult::Ran(run) => {
                let Run {
                    planned,
                    started_at_ms,
                    duration,
                    result,
                } = *run;
                cell.counters.actions += 1;
                let result = match result {
                    Ok(outcome) => {
                        Metrics::add(&metrics.actions_succeeded, 1);
                        self.count(cell, &outcome);
                        cell.failures = 0;
                        cell.conflicts = 0;
                        cell.last_error = None;
                        let strikes = cell
                            .blocked
                            .iter()
                            .find(|block| block.key == planned.key)
                            .map_or(0, |block| block.strikes);
                        cell.blocked.retain(|block| block.key != planned.key);
                        cell.request(now);
                        if outcome.made_progress(&planned.action) {
                            RunResult::Done(outcome)
                        } else {
                            Metrics::add(&metrics.stalls, 1);
                            cell.counters.stalls += 1;
                            log::warn!(
                                "maintenance of {table} made no progress with {}; setting it aside",
                                planned.action.procedure()
                            );
                            cell.blocked.push(Block {
                                key: planned.key.clone(),
                                until: now + self.backoff(strikes + 1),
                                strikes: strikes + 1,
                                released: false,
                            });
                            RunResult::NoProgress(outcome)
                        }
                    }
                    Err(error) if error.is_conflict() => {
                        Metrics::add(&metrics.conflicts, 1);
                        cell.counters.conflicts += 1;
                        cell.conflicts += 1;
                        if cell.conflicts > self.config.max_conflict_retries {
                            self.failed(cell, error.to_string(), now);
                        } else {
                            cell.request(now);
                        }
                        RunResult::Conflict(error.to_string())
                    }
                    Err(error) => {
                        Metrics::add(&metrics.actions_failed, 1);
                        log::warn!(
                            "maintenance of {table} failed in {}: {error}",
                            planned.action.procedure()
                        );
                        self.failed(cell, error.to_string(), now);
                        RunResult::Failed(error.to_string())
                    }
                };
                cell.runs.push_front(RunRecord {
                    reason: planned.reason,
                    action: planned.action,
                    input_files: planned.input_files,
                    input_bytes: planned.input_bytes,
                    started_at_ms,
                    duration,
                    result,
                });
                cell.runs.truncate(self.config.recent_runs);
            }
        }
    }

    fn count(&self, cell: &mut Cell, outcome: &Outcome) {
        let metrics = &self.shared.metrics;
        match *outcome {
            Outcome::RewriteDataFiles {
                rewritten_data_files,
                added_data_files,
                rewritten_bytes,
                removed_delete_files,
                ..
            } => {
                Metrics::add(&metrics.rewritten_data_files, rewritten_data_files);
                Metrics::add(&metrics.added_data_files, added_data_files);
                Metrics::add(&metrics.rewritten_bytes, rewritten_bytes);
                Metrics::add(&metrics.removed_delete_files, removed_delete_files);
                cell.counters.rewritten_data_files += rewritten_data_files;
                cell.counters.added_data_files += added_data_files;
                cell.counters.rewritten_bytes += rewritten_bytes;
            }
            Outcome::ExpireSnapshots {
                deleted_manifest_lists,
                ..
            } => Metrics::add(&metrics.expired_snapshots, deleted_manifest_lists),
            Outcome::RewriteManifests {
                rewritten_manifests,
                ..
            } => Metrics::add(&metrics.rewritten_manifests, rewritten_manifests),
        }
    }

    fn failed(&mut self, cell: &mut Cell, error: String, now: Instant) {
        cell.failures += 1;
        cell.counters.failures += 1;
        cell.last_error = Some(error);
        let until = now + self.backoff(cell.failures);
        cell.backoff_until = Some(until);
        cell.due_at = Some(until);
    }

    /// Lets running jobs finish within the grace, cancels the rest, and releases every
    /// table's pressure.
    async fn stop(mut self) {
        self.shared.stopped.store(true, Ordering::Relaxed);
        let grace = tokio::time::sleep(self.config.shutdown_grace);
        tokio::pin!(grace);
        loop {
            tokio::select! {
                joined = self.jobs.join_next_with_id() => match joined {
                    Some(joined) => self.finished(joined),
                    None => break,
                },
                _ = &mut grace => {
                    self.jobs.shutdown().await;
                    break;
                }
            }
        }
        for cell in self.shared.lock().values_mut() {
            cell.running = false;
            cell.due_at = None;
            cell.pressure.send_if_modified(|pressure| {
                std::mem::replace(pressure, Pressure::None) != Pressure::None
            });
        }
    }
}
