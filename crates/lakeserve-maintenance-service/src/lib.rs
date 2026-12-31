//! Background maintenance of the Iceberg tables that Lakeserve maintains: compaction of small
//! files, delete clean-up, snapshot expiry and statistics upkeep.
//!
//! The service learns of changes only by reading table metadata through the catalog. A slow loop
//! lists the allowed catalogs for tables that set [`lakeserve_maintenance::MAINTAINED_PROPERTY`]; a fast loop
//! compares each table's current snapshot with the last one seen, every few seconds for tables
//! that changed recently and less often for idle ones. File pressure seen by inserts brings
//! forward the affected table's next check. It recognises its own commits by the
//! snapshot IDs that its session planned. For each table it refreshes the
//! [`FileCounts`], asks [`lakeserve_maintenance::plan`] for the next action and runs it as
//! the SQL procedure that does the same ([`execute`]).
//!
//! It needs only catalog access and a job runner (through [`Sessions`]), a [`Clock`] and the
//! tables' policies. It never calls the insert path. It keeps nothing that a restart loses and
//! correctness needs: counts, the last snapshot seen and backoff timers are rebuilt or reset
//! from table metadata. Two services on one table are safe: the one whose commit loses retries
//! later, and its written files are deleted.

pub mod execute;
#[cfg(test)]
mod tests;

use std::cmp::Reverse;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use datafusion::common::Result;
use datafusion::prelude::SessionContext;
use lakeserve_common_datafusion::session::policy::QueryPolicy;
use lakeserve_iceberg::OrphanSweepStats;
use lakeserve_iceberg::catalog_tables::{MaintenanceTarget, list_iceberg_tables};
use lakeserve_iceberg::file_counts::{FileCounts, recluster};
use lakeserve_iceberg::utils::snapshot_id::GeneratedSnapshotIds;
use lakeserve_maintenance::{
    Action, Backlog, InsertPressure, LastRuns, Policy, PressureLevel, TableFileCounts, plan,
};
use log::{debug, info, warn};
use rand::RngExt;
use serde::Serialize;
use tokio::sync::Notify;
use tokio::task::{JoinHandle, JoinSet};
use tokio_util::sync::CancellationToken;

/// How often the catalogs are listed for maintained tables.
const DISCOVERY_INTERVAL: Duration = Duration::from_secs(60);
/// How often a table that changed recently is looked at, and the longest a table that has not
/// changed for a while waits between looks.
const FAST_CHECK: Duration = Duration::from_secs(2);
const IDLE_CHECK: Duration = Duration::from_secs(60);
/// The wait after a commit lost to another one, and the waits after failures, doubling.
const CONFLICT_BACKOFF: Duration = Duration::from_secs(2);
const FAILURE_BACKOFF_MIN: Duration = Duration::from_secs(5);
const FAILURE_BACKOFF_MAX: Duration = Duration::from_secs(5 * 60);
/// The step of the fast loop.
const TICK: Duration = Duration::from_millis(500);

/// Where the service gets the session it reads catalogs and runs procedures in.
#[async_trait]
pub trait Sessions: Send + Sync {
    /// A session of the server's own, whose job runner runs what the service plans.
    async fn session(&self) -> Result<SessionContext>;
}

/// The time, in milliseconds since the epoch.
pub trait Clock: Send + Sync {
    fn now_ms(&self) -> i64;
}

/// The system's clock.
pub struct SystemClock;

impl Clock for SystemClock {
    fn now_ms(&self) -> i64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |since| {
                i64::try_from(since.as_millis()).unwrap_or(i64::MAX)
            })
    }
}

/// What the service is set up with.
#[derive(Debug, Clone)]
pub struct MaintenanceOptions {
    /// The catalogs whose tables may be maintained.
    pub catalogs: Vec<String>,
    /// The actions that run at once over all tables. A table runs one at a time.
    pub concurrency: usize,
    /// How long a started service leaves the tables it finds alone, so that the first queries
    /// after a start have the machine to themselves. Inserts under pressure don't wait for it.
    pub startup_delay: Duration,
    /// How long a stopping service waits for running actions before it cancels them.
    pub shutdown_grace: Duration,
}

/// What the service reports of itself, for `GET /v1/maintenance`.
#[derive(Debug, Clone, Serialize)]
pub struct ServiceStatus {
    pub enabled: bool,
    pub catalogs: Vec<String>,
    pub running: usize,
    pub tables: Vec<TableStatus>,
}

/// What the service knows of one maintained table.
#[derive(Debug, Clone, Serialize)]
pub struct TableStatus {
    pub table: String,
    pub snapshot_id: Option<i64>,
    pub running: Option<&'static str>,
    pub backlog: Option<Backlog>,
    pub next: Option<&'static str>,
    pub consecutive_failures: u32,
    pub last_error: Option<String>,
}

/// Counts of what the service did, for Prometheus.
#[derive(Debug, Default)]
pub struct Counters {
    pub checks: AtomicU64,
    pub compactions: AtomicU64,
    pub compacted_files: AtomicU64,
    pub compacted_bytes: AtomicU64,
    pub delete_rewrites: AtomicU64,
    pub expiries: AtomicU64,
    pub orphan_candidates: AtomicU64,
    pub orphan_bytes_found: AtomicU64,
    pub orphan_bytes_deleted: AtomicU64,
    pub statistics: AtomicU64,
    pub conflicts: AtomicU64,
    pub failures: AtomicU64,
    pub cancelled: AtomicU64,
}

impl Counters {
    fn compacted(&self, files: usize, bytes: u64) {
        self.compacted_files
            .fetch_add(files as u64, Ordering::Relaxed);
        self.compacted_bytes.fetch_add(bytes, Ordering::Relaxed);
        self.compactions.fetch_add(1, Ordering::Relaxed);
    }

    /// The counters as `(name, help, value)`.
    pub fn described(&self) -> Vec<(&'static str, &'static str, u64)> {
        let get = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        vec![
            (
                "checks_total",
                "Looks at a table's current snapshot.",
                get(&self.checks),
            ),
            (
                "compactions_total",
                "Compactions committed.",
                get(&self.compactions),
            ),
            (
                "compacted_files_total",
                "Data files that compactions replaced.",
                get(&self.compacted_files),
            ),
            (
                "compacted_bytes_total",
                "Bytes of the data files that compactions replaced.",
                get(&self.compacted_bytes),
            ),
            (
                "delete_rewrites_total",
                "Rewrites of data files for their deletes.",
                get(&self.delete_rewrites),
            ),
            (
                "expiries_total",
                "Snapshot expiries run.",
                get(&self.expiries),
            ),
            (
                "orphan_candidates_total",
                "Candidate files reported by successful orphan sweeps, whether deleted or not.",
                get(&self.orphan_candidates),
            ),
            (
                "orphan_bytes_found_total",
                "Bytes of candidate orphan files found by orphan sweeps.",
                get(&self.orphan_bytes_found),
            ),
            (
                "orphan_bytes_deleted_total",
                "Bytes of orphan files deleted by orphan sweeps.",
                get(&self.orphan_bytes_deleted),
            ),
            (
                "statistics_total",
                "Statistics computations run.",
                get(&self.statistics),
            ),
            (
                "conflicts_total",
                "Actions whose commit lost to another commit.",
                get(&self.conflicts),
            ),
            (
                "failures_total",
                "Actions that failed otherwise.",
                get(&self.failures),
            ),
            (
                "cancelled_total",
                "Actions cancelled by a stopping server.",
                get(&self.cancelled),
            ),
        ]
    }
}

#[derive(Debug, Default)]
struct TableState {
    /// Whether a task looks at or acts on the table now.
    busy: bool,
    running: Option<&'static str>,
    next_check_ms: i64,
    /// Break ties by the last slot assigned to this table.
    /// Successful actions can run again immediately, even within one clock tick.
    last_dispatch: u64,
    /// A pressure check saw a snapshot we have not looked at. The scheduler
    /// still owns the next check, its concurrency slot and any retry delay.
    pressure_hint: Option<(i64, PressureLevel)>,
    backing_off: bool,
    /// The wait before the next look while the table does not change.
    idle_wait: Duration,
    last_seen: Option<i64>,
    own: Arc<GeneratedSnapshotIds>,
    uuid: Option<String>,
    backlog: Option<Backlog>,
    next: Option<&'static str>,
    last_runs: LastRuns,
    consecutive_failures: u32,
    last_error: Option<String>,
}

impl TableState {
    fn request_check(&mut self, snapshot: i64, level: PressureLevel) {
        if self.last_seen == Some(snapshot) {
            return;
        }
        self.pressure_hint = Some((snapshot, level));
        if !self.busy && !self.backing_off {
            self.next_check_ms = 0;
        }
    }

    fn schedule(&mut self, now: i64, wait: Duration, backing_off: bool) {
        self.backing_off = backing_off;
        // An insert may have seen another snapshot while this check was in
        // flight. Recheck it once, preserving conflict and failure backoff.
        if self
            .pressure_hint
            .is_some_and(|(id, _)| Some(id) == self.last_seen)
        {
            self.pressure_hint = None;
        }
        self.next_check_ms = if !backing_off && self.pressure_hint.is_some() {
            now
        } else {
            now + millis(wait)
        };
    }
}

struct Shared {
    options: MaintenanceOptions,
    sessions: Arc<dyn Sessions>,
    counts: Arc<FileCounts>,
    clock: Arc<dyn Clock>,
    tables: Mutex<HashMap<Vec<String>, TableState>>,
    counters: Counters,
    wake: Notify,
    /// Set to list the catalogs again at once.
    rediscover: AtomicBool,
    /// When a table that a listing finds may be looked at first.
    first_check_ms: AtomicI64,
    stopping: CancellationToken,
    cancel: CancellationToken,
}

impl Shared {
    fn now(&self) -> i64 {
        self.clock.now_ms()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<Vec<String>, TableState>> {
        self.tables.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The background maintenance of the tables of some catalogs.
pub struct MaintenanceService {
    shared: Arc<Shared>,
    task: Mutex<Option<JoinHandle<()>>>,
}

impl MaintenanceService {
    /// Starts maintaining the maintained tables of `options.catalogs`, keeping their counts in
    /// `counts`.
    pub fn start(
        options: MaintenanceOptions,
        sessions: Arc<dyn Sessions>,
        counts: Arc<FileCounts>,
        clock: Arc<dyn Clock>,
    ) -> Arc<Self> {
        let first_check_ms = clock.now_ms().saturating_add(millis(options.startup_delay));
        let shared = Arc::new(Shared {
            options,
            sessions,
            counts,
            clock,
            tables: Mutex::default(),
            counters: Counters::default(),
            wake: Notify::new(),
            rediscover: AtomicBool::new(false),
            first_check_ms: AtomicI64::new(first_check_ms),
            stopping: CancellationToken::new(),
            cancel: CancellationToken::new(),
        });
        info!(
            "table maintenance started for catalogs {:?}",
            shared.options.catalogs
        );
        let task = tokio::spawn(run(Arc::clone(&shared)));
        Arc::new(Self {
            shared,
            task: Mutex::new(Some(task)),
        })
    }

    /// Stops looking at tables, waits up to the shutdown grace for running actions, then cancels
    /// those still running.
    pub async fn shutdown(&self) {
        self.shared.stopping.cancel();
        self.shared.wake.notify_one();
        let task = self
            .task
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(task) = task {
            let _ = task.await;
        }
    }

    /// Cancels the running actions at once, as a server killed during them would leave them.
    pub fn cancel_running(&self) {
        self.shared.stopping.cancel();
        self.shared.cancel.cancel();
    }

    /// Asks for an immediate listing of the catalogs and look at every table, also within the
    /// startup delay.
    pub fn wake(&self) {
        self.shared.first_check_ms.store(0, Ordering::Release);
        self.shared.rediscover.store(true, Ordering::Release);
        for state in self.shared.lock().values_mut() {
            state.next_check_ms = 0;
        }
        self.shared.wake.notify_one();
    }

    /// Bring forward just the pressured table on the next scheduler tick,
    /// including a newly created table discovery has not listed yet. The hint
    /// never authorizes a rewrite. The check reloads the table, verifies that
    /// it is still maintained and plans from its current files.
    pub fn on_insert_pressure(&self, counts: &TableFileCounts, pressure: InsertPressure) {
        let level = match pressure {
            InsertPressure::None => return,
            InsertPressure::Slow { .. } => PressureLevel::Slow,
            InsertPressure::Reject { .. } => PressureLevel::Reject,
        };
        let (Some(snapshot), Some(catalog)) = (counts.snapshot_id, counts.name.first()) else {
            return;
        };
        if !counts.maintained
            || self.shared.stopping.is_cancelled()
            || !self.shared.options.catalogs.contains(catalog)
        {
            return;
        }
        let mut tables = self.shared.lock();
        let state = match tables.get_mut(&counts.name) {
            Some(state) => state,
            None => tables.entry(counts.name.clone()).or_default(),
        };
        state.request_check(snapshot, level);
    }

    pub fn status(&self) -> ServiceStatus {
        let tables = self.shared.lock();
        let mut listed: Vec<TableStatus> = tables
            .iter()
            .map(|(name, state)| TableStatus {
                table: name.join("."),
                snapshot_id: state.last_seen,
                running: state.running,
                backlog: state.backlog.clone(),
                next: state.next,
                consecutive_failures: state.consecutive_failures,
                last_error: state.last_error.clone(),
            })
            .collect();
        listed.sort_by(|a, b| a.table.cmp(&b.table));
        ServiceStatus {
            enabled: true,
            catalogs: self.shared.options.catalogs.clone(),
            running: tables
                .values()
                .filter(|state| state.running.is_some())
                .count(),
            tables: listed,
        }
    }

    pub fn counters(&self) -> &Counters {
        &self.shared.counters
    }
}

/// Choose up to `slots` checks while the scheduler holds the table lock. An
/// equally pressured table can keep becoming ready after every compaction.
/// Let its peers take a turn before running it again. Partition by rank so we
/// only clone and order the names for the checks we start.
fn claim_checks(
    tables: &mut HashMap<Vec<String>, TableState>,
    now: i64,
    slots: usize,
    dispatch: &mut u64,
) -> Vec<Vec<String>> {
    let mut ready: Vec<_> = tables
        .iter_mut()
        .filter(|(_, state)| !state.busy && state.next_check_ms <= now)
        .map(|(name, state)| {
            let rank = (Reverse(table_priority(state)), state.last_dispatch, name);
            (rank, state)
        })
        .collect();
    if ready.len() > slots {
        ready.select_nth_unstable_by_key(slots, |(rank, _)| *rank);
        ready.truncate(slots);
    }
    // Order the selected slots too. If a whole wave shared a dispatch number,
    // ties could keep favoring the same name when the last wave is partial.
    ready.sort_unstable_by_key(|(rank, _)| *rank);
    ready
        .into_iter()
        .map(|((_, _, name), state)| {
            state.busy = true;
            state.pressure_hint = None;
            *dispatch += 1;
            state.last_dispatch = *dispatch;
            name.clone()
        })
        .collect()
}

async fn run(shared: Arc<Shared>) {
    let mut tasks: JoinSet<()> = JoinSet::new();
    let mut dispatch = 0;
    let concurrency = shared.options.concurrency.max(1);
    let mut next_discovery = 0i64;
    loop {
        if shared.stopping.is_cancelled() {
            break;
        }
        let now = shared.now();
        if shared.rediscover.swap(false, Ordering::AcqRel) || now >= next_discovery {
            tokio::select! {
                () = shared.stopping.cancelled() => break,
                () = discover(&shared) => {}
            }
            next_discovery = shared.now() + millis(DISCOVERY_INTERVAL);
        }
        while tasks.try_join_next().is_some() {}
        if tasks.len() < concurrency {
            let checks = claim_checks(
                &mut shared.lock(),
                now,
                concurrency - tasks.len(),
                &mut dispatch,
            );
            for name in checks {
                tasks.spawn(check(Arc::clone(&shared), name));
            }
        }
        tokio::select! {
            () = shared.stopping.cancelled() => break,
            () = shared.wake.notified() => {}
            Some(_) = tasks.join_next(), if !tasks.is_empty() => {}
            () = tokio::time::sleep(TICK) => {}
        }
    }
    let drain = async { while tasks.join_next().await.is_some() {} };
    if tokio::time::timeout(shared.options.shutdown_grace, drain)
        .await
        .is_err()
    {
        shared.cancel.cancel();
        while tasks.join_next().await.is_some() {}
    }
    info!("table maintenance stopped");
}

/// Lists the allowed catalogs for maintained tables, and forgets the tables no longer there.
async fn discover(shared: &Shared) {
    let ctx = match shared.sessions.session().await {
        Ok(ctx) => ctx,
        Err(error) => {
            warn!("table maintenance cannot open its session: {error}");
            return;
        }
    };
    let mut found = HashSet::new();
    let mut listed = HashSet::new();
    for catalog in &shared.options.catalogs {
        match list_iceberg_tables(&ctx, catalog).await {
            Ok(tables) => {
                listed.insert(catalog.clone());
                found.extend(tables.into_iter().map(|table| table.name));
            }
            Err(error) => warn!("table maintenance cannot list catalog {catalog}: {error}"),
        }
    }
    let mut tables = shared.lock();
    // Read under the lock, so that `wake` changes it before or finds the tables added here.
    let next_check_ms = shared.first_check_ms.load(Ordering::Acquire);
    tables.retain(|name, state| {
        state.busy
            || state.pressure_hint.is_some()
            || found.contains(name)
            || name
                .first()
                .is_some_and(|catalog| !listed.contains(catalog))
    });
    for name in found {
        tables.entry(name).or_insert_with(|| TableState {
            next_check_ms,
            idle_wait: FAST_CHECK,
            ..TableState::default()
        });
    }
}

/// What a look at a table ended with.
enum Outcome {
    /// The table is gone or not maintained.
    Gone,
    /// Nothing to do; `changed` if others committed since the last look.
    Idle {
        changed: bool,
    },
    /// An action ran; look again soon.
    Acted,
    Conflict,
    Failed(String),
    Cancelled,
}

/// Looks at one table and runs its next action if one is due.
async fn check(shared: Arc<Shared>, name: Vec<String>) {
    shared.counters.checks.fetch_add(1, Ordering::Relaxed);
    let outcome = tokio::select! {
        biased;
        () = shared.cancel.cancelled() => Outcome::Cancelled,
        outcome = look(&shared, &name) => outcome,
    };
    let now = shared.now();
    let mut tables = shared.lock();
    if matches!(outcome, Outcome::Gone) {
        tables.remove(&name);
        return;
    }
    let Some(state) = tables.get_mut(&name) else {
        return;
    };
    state.busy = false;
    let running = state.running.take().is_some();
    let backing_off = matches!(outcome, Outcome::Conflict | Outcome::Failed(_));
    let wait = match outcome {
        Outcome::Gone => return,
        Outcome::Idle { changed: true } => {
            state.idle_wait = FAST_CHECK;
            FAST_CHECK
        }
        Outcome::Idle { changed: false } => {
            state.idle_wait = (state.idle_wait * 2).clamp(FAST_CHECK, IDLE_CHECK);
            state.idle_wait
        }
        Outcome::Acted => {
            state.consecutive_failures = 0;
            state.last_error = None;
            Duration::ZERO
        }
        Outcome::Conflict => {
            shared.counters.conflicts.fetch_add(1, Ordering::Relaxed);
            CONFLICT_BACKOFF
        }
        Outcome::Failed(error) => {
            shared.counters.failures.fetch_add(1, Ordering::Relaxed);
            warn!("table maintenance of {} failed: {error}", name.join("."));
            state.consecutive_failures += 1;
            state.last_error = Some(error);
            let doublings = state.consecutive_failures.saturating_sub(1).min(16);
            (FAILURE_BACKOFF_MIN * 2u32.pow(doublings)).min(FAILURE_BACKOFF_MAX)
        }
        Outcome::Cancelled => {
            if running {
                shared.counters.cancelled.fetch_add(1, Ordering::Relaxed);
            }
            Duration::ZERO
        }
    };
    state.schedule(now, wait, backing_off);
}

async fn look(shared: &Shared, name: &[String]) -> Outcome {
    let ctx = match shared.sessions.session().await {
        Ok(ctx) => ctx,
        Err(error) => return Outcome::Failed(error.to_string()),
    };
    let counts = match shared.counts.refresh(&ctx, name).await {
        Ok(Some(counts)) if counts.maintained => counts,
        Ok(_) => return Outcome::Gone,
        Err(error) => return Outcome::Failed(error.to_string()),
    };
    let policy = Policy::for_table(&counts.properties);
    let now = shared.now();
    let (last_seen, last_runs, own) = {
        let mut tables = shared.lock();
        let Some(state) = tables.get_mut(name) else {
            return Outcome::Gone;
        };
        if state.uuid != counts.uuid {
            *state = TableState {
                busy: true,
                last_dispatch: state.last_dispatch,
                uuid: counts.uuid.clone(),
                idle_wait: FAST_CHECK,
                pressure_hint: state.pressure_hint,
                ..TableState::default()
            };
        }
        if state.last_runs.orphan_ms.is_none() {
            state.last_runs.orphan_ms = Some(initial_orphan_ms(now, policy.orphan_interval));
        }
        (state.last_seen, state.last_runs, Arc::clone(&state.own))
    };
    let changed = counts.snapshot_id != last_seen
        && counts
            .history()
            .iter()
            .take_while(|snapshot| Some(snapshot.id) != last_seen)
            .any(|snapshot| !own.contains(snapshot.id));
    let mut planned = plan(&counts, &policy, now, &last_runs);
    if planned.actions.is_empty()
        && let Some(action) = recluster(&ctx, &counts, &policy, now)
    {
        planned.actions.push(action);
    }
    {
        let mut tables = shared.lock();
        if let Some(state) = tables.get_mut(name) {
            state.last_seen = counts.snapshot_id;
            state.next = planned.next().map(Action::kind);
            state.backlog = Some(planned.backlog);
        }
    }
    let Some(action) = planned.actions.into_iter().next() else {
        return Outcome::Idle { changed };
    };
    // Do not let optional work take a maintenance slot while another table needs compaction.
    if matches!(action, Action::RemoveOrphanFiles | Action::Recluster { .. }) {
        let compaction_waiting = shared.lock().iter().any(|(other_name, other)| {
            other_name.as_slice() != name
                && !other.busy
                && ((other.pressure_hint.is_some() && other.next_check_ms <= now)
                    || other.next == Some("compact")
                    || other
                        .backlog
                        .as_ref()
                        .is_some_and(|b| b.pressure >= Some(PressureLevel::Compact)))
        });
        if compaction_waiting {
            shared.wake.notify_one();
            return Outcome::Idle { changed: true };
        }
    }
    let target = match MaintenanceTarget::load(&ctx, name).await {
        Ok(Some(t)) if counts.uuid == Some(t.0.to_string()) => t,
        Ok(_) => return Outcome::Gone,
        Err(error) => return Outcome::Failed(error.to_string()),
    };
    if shared.stopping.is_cancelled() {
        return Outcome::Idle { changed };
    }
    let ids = Arc::new(GeneratedSnapshotIds::default());
    let orphan_stats = Arc::new(OrphanSweepStats::default());
    if let Some(state) = shared.lock().get_mut(name) {
        state.running = Some(action.kind());
        state.own = Arc::clone(&ids);
    }
    let sql = match execute::statement(name, &action, &policy, counts.sorted) {
        Ok(sql) => sql,
        Err(error) => return Outcome::Failed(error.to_string()),
    };
    debug!("table maintenance of {}: {sql}", name.join("."));
    let result = execute::run(
        &action_session(&ctx, ids, target, Arc::clone(&orphan_stats)),
        &sql,
    )
    .await;
    finish(shared, name, action, result, &orphan_stats)
}

fn finish(
    shared: &Shared,
    name: &[String],
    action: Action,
    result: Result<u64>,
    orphan_stats: &OrphanSweepStats,
) -> Outcome {
    let conflict = result.as_ref().is_err_and(execute::is_conflict);
    let finished = shared.now();
    if let Some(state) = shared.lock().get_mut(name) {
        match action {
            Action::RemoveOrphanFiles => state.last_runs.orphan_ms = Some(finished),
            _ if conflict => {}
            Action::ExpireSnapshots { .. } => state.last_runs.expire_ms = Some(finished),
            Action::ComputeStats => state.last_runs.stats_ms = Some(finished),
            Action::RemoveDeletes { .. } => state.last_runs.deletes_ms = Some(finished),
            Action::Compact { .. } | Action::Recluster { .. } => {}
        }
    }
    let rows = match result {
        Ok(rows) => rows,
        Err(_) if conflict => return Outcome::Conflict,
        Err(error) => return Outcome::Failed(error.to_string()),
    };
    let counters = &shared.counters;
    let (counter, count) = match action {
        Action::Compact { runs } => {
            counters.compacted(
                runs.iter().map(|run| run.paths.len()).sum(),
                runs.iter().map(|run| run.bytes).sum(),
            );
            return Outcome::Acted;
        }
        Action::Recluster { paths, bytes } => {
            counters.compacted(paths.len(), bytes);
            return Outcome::Acted;
        }
        Action::RemoveDeletes { .. } => (&counters.delete_rewrites, 1),
        Action::ExpireSnapshots { .. } => (&counters.expiries, 1),
        Action::ComputeStats => (&counters.statistics, 1),
        Action::RemoveOrphanFiles => {
            counters
                .orphan_bytes_found
                .fetch_add(orphan_stats.bytes_found(), Ordering::Relaxed);
            counters
                .orphan_bytes_deleted
                .fetch_add(orphan_stats.bytes_deleted(), Ordering::Relaxed);
            (&counters.orphan_candidates, rows)
        }
    };
    counter.fetch_add(count, Ordering::Relaxed);
    Outcome::Acted
}

/// Spreads a table's first orphan sweep randomly across `[now, now + interval]`, as ClickHouse's
/// `cleanup_delay_period_random_add` does, so restarts never sweep every maintained table at once.
fn initial_orphan_ms(now: i64, interval: Duration) -> i64 {
    let interval_ms = millis(interval);
    if interval_ms <= 0 {
        return now;
    }
    let jitter_ms = rand::rng().random_range(0..=interval_ms);
    now.saturating_sub(interval_ms.saturating_sub(jitter_ms))
}

fn table_priority(state: &TableState) -> u8 {
    let pressure = state
        .backlog
        .as_ref()
        .and_then(|b| b.pressure)
        .max(state.pressure_hint.map(|(_, level)| level));
    match pressure {
        Some(PressureLevel::Reject) => return 5,
        Some(PressureLevel::Slow) => return 4,
        Some(PressureLevel::Compact) => return 3,
        _ => {}
    }
    match state.next {
        Some("compact") => 2,
        Some("remove_orphan_files") => 0,
        _ => 1,
    }
}

fn millis(duration: Duration) -> i64 {
    i64::try_from(duration.as_millis()).unwrap_or(i64::MAX)
}

fn action_session(
    ctx: &SessionContext,
    ids: Arc<GeneratedSnapshotIds>,
    target: MaintenanceTarget,
    orphan_stats: Arc<OrphanSweepStats>,
) -> SessionContext {
    let mut state = ctx.state();
    let config = state.config_mut();
    QueryPolicy {
        background: true,
        ..QueryPolicy::of(config)
    }
    .install(config);
    config.set_extension(ids);
    config.set_extension(Arc::new(target));
    config.set_extension(orphan_stats);
    SessionContext::new_with_state(state)
}
