//! Automatic background maintenance for Iceberg tables: discovers tables in configured catalogs,
//! watches commits, compacts small data files and deletes directly through Iceberg physical plans,
//! expires old snapshots, and exposes backpressure to buffered ingest.

mod policy;
#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::{Duration, Instant};

use datafusion::common::{DataFusionError, Result};
use datafusion::prelude::SessionContext;
use futures::TryStreamExt;
use lakeserve_common::config::{CatalogConfig, MaintenanceConfig};
use lakeserve_common_datafusion::error::CommitValidationError;
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;
use lakeserve_common_datafusion::session::activity::ActivityTracker;
use lakeserve_common_datafusion::session::job::JobService;
use lakeserve_common_datafusion::session::policy::QueryPolicy;
use lakeserve_iceberg::commit_observer::{CommitObserver, CommitObservers, TableCommit};
use lakeserve_iceberg::live_files::{
    expire_snapshots_direct, list_iceberg_tables, load_live_table, plan_direct_rewrite,
    rewrite_snapshot_counts,
};
use lakeserve_ingest::{Pressure, PublishGate, TableId};
use lakeserve_session::session_manager::SessionManager;
use log::{debug, info, warn};
use serde::Serialize;
use tokio::sync::Notify;
use tokio::task::{JoinHandle, JoinSet};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

pub use self::policy::Debt;
use self::policy::{Action, PolicyConfig, RewriteAction, assess, urgency};
use crate::ingest::sink::table_name;

/// The Iceberg table property that opts a table in (`true`) or out (`false`) of automatic
/// maintenance.
pub const ENABLED_PROPERTY: &str = "lakeserve.maintenance.enabled";

const USER_ID: &str = "maintenance";
const DISCOVERY_INTERVAL: Duration = Duration::from_secs(5 * 60);
const CONFLICT_BACKOFF: Duration = Duration::from_millis(500);
const FAILURE_BACKOFF_MIN: Duration = Duration::from_secs(2);
const FAILURE_BACKOFF_MAX: Duration = Duration::from_secs(5 * 60);
const NO_PROGRESS_COOLDOWN: Duration = Duration::from_secs(30);

/// Hooks passed into [`crate::entrypoint::serve_with`] so metrics and buffered ingest can reach
/// the maintenance service once started.
#[derive(Clone, Default)]
pub struct MaintenanceHooks {
    pub running: Arc<RunningMaintenance>,
}

/// Slot populated once [`MaintenanceService::start`] runs, shared with Prometheus metrics and
/// buffered ingest's [`PublishGate`].
#[derive(Default)]
pub struct RunningMaintenance {
    service: OnceLock<Arc<MaintenanceService>>,
}

impl RunningMaintenance {
    pub fn get(&self) -> Option<&Arc<MaintenanceService>> {
        self.service.get()
    }

    pub(crate) fn set(&self, service: Arc<MaintenanceService>) {
        let _ = self.service.set(service);
    }

    /// A [`PublishGate`] that forwards each table's current maintenance [`Pressure`] to ingest.
    pub fn gate(self: &Arc<Self>) -> Arc<dyn PublishGate> {
        Arc::new(MaintenanceGate(Arc::clone(self)))
    }
}

struct MaintenanceGate(Arc<RunningMaintenance>);

impl PublishGate for MaintenanceGate {
    fn pressure(&self, table: &TableId) -> Pressure {
        let Some(service) = self.0.get() else {
            return Pressure::None;
        };
        service.pressure_of(table_name(table))
    }
}

/// Snapshot of maintenance state returned by `GET /v1/maintenance` and Prometheus metrics.
#[derive(Clone, Debug, Serialize)]
pub struct ServiceStatus {
    pub enabled: bool,
    pub catalogs: Vec<String>,
    pub running: usize,
    pub tables: Vec<TableStatus>,
}

/// Maintenance state of one Iceberg table.
#[derive(Clone, Debug, Serialize)]
pub struct TableStatus {
    pub table: String,
    pub pressure: Pressure,
    pub running: Option<String>,
    pub debt: Option<Debt>,
    pub consecutive_failures: u32,
    pub last_error: Option<String>,
}

#[derive(Default)]
struct Counters {
    rewrites: AtomicU64,
    rewritten_files: AtomicU64,
    added_files: AtomicU64,
    removed_delete_files: AtomicU64,
    expirations: AtomicU64,
    expired_snapshots: AtomicU64,
    deleted_files: AtomicU64,
    conflicts: AtomicU64,
    failures: AtomicU64,
}

impl Counters {
    fn described(&self) -> Vec<(&'static str, &'static str, u64)> {
        let load = |c: &AtomicU64| c.load(Ordering::Relaxed);
        vec![
            (
                "rewrites",
                "Data-file rewrites committed by automatic maintenance.",
                load(&self.rewrites),
            ),
            (
                "rewritten_files",
                "Data files replaced by automatic maintenance.",
                load(&self.rewritten_files),
            ),
            (
                "added_files",
                "Data files written by automatic maintenance.",
                load(&self.added_files),
            ),
            (
                "removed_delete_files",
                "Delete files removed by automatic maintenance.",
                load(&self.removed_delete_files),
            ),
            (
                "expirations",
                "Snapshot expirations committed by automatic maintenance.",
                load(&self.expirations),
            ),
            (
                "expired_snapshots",
                "Snapshots expired by automatic maintenance.",
                load(&self.expired_snapshots),
            ),
            (
                "deleted_files",
                "Storage files deleted by snapshot expiry.",
                load(&self.deleted_files),
            ),
            (
                "conflicts",
                "Maintenance actions that hit a concurrent commit conflict and will retry.",
                load(&self.conflicts),
            ),
            (
                "failures",
                "Maintenance state reads or actions that failed.",
                load(&self.failures),
            ),
        ]
    }
}

/// Which catalogs are maintained and whether each catalog defaults to on (`iceberg_local`) or
/// opt-in.
#[derive(Clone)]
struct Scope {
    catalogs: HashMap<String, bool>,
    catalog_names: Vec<String>,
}

impl Scope {
    fn new(entries: Vec<(String, bool)>) -> Self {
        let catalog_names = entries.iter().map(|(name, _)| name.clone()).collect();
        let catalogs = entries.into_iter().collect();
        Self {
            catalogs,
            catalog_names,
        }
    }

    fn includes_catalog(&self, catalog: &str) -> bool {
        self.catalogs.contains_key(catalog)
    }

    fn table_enabled(&self, catalog: &str, properties: &HashMap<String, String>) -> bool {
        let Some(&default_on) = self.catalogs.get(catalog) else {
            return false;
        };
        match properties.get(ENABLED_PROPERTY).map(String::as_str) {
            Some(v) if v.eq_ignore_ascii_case("true") => true,
            Some(v) if v.eq_ignore_ascii_case("false") => false,
            _ => default_on,
        }
    }
}

#[derive(Default)]
struct TableEntry {
    dirty: bool,
    running: Option<String>,
    debt: Option<Debt>,
    pressure: Pressure,
    consecutive_failures: u32,
    last_error: Option<String>,
    retry_at: Option<Instant>,
}

#[derive(Default)]
struct SchedulerState {
    tables: BTreeMap<Vec<String>, TableEntry>,
}

impl SchedulerState {
    fn running_count(&self) -> usize {
        self.tables.values().filter(|t| t.running.is_some()).count()
    }

    fn mark_dirty(&mut self, table: Vec<String>) {
        let entry = self.tables.entry(table).or_default();
        entry.dirty = true;
    }

    fn next_candidate(&mut self, now: Instant, max_snapshots: u32) -> Option<Vec<String>> {
        let mut best: Option<((Pressure, u64), Vec<String>)> = None;
        for (name, entry) in &self.tables {
            if !entry.dirty || entry.running.is_some() {
                continue;
            }
            if entry.retry_at.is_some_and(|at| now < at) {
                continue;
            }
            let score = entry
                .debt
                .as_ref()
                .map_or((Pressure::None, u64::MAX), |debt| {
                    urgency(debt, entry.pressure, max_snapshots)
                });
            if best
                .as_ref()
                .is_none_or(|(best_score, _)| score > *best_score)
            {
                best = Some((score, name.clone()));
            }
        }
        let (_, name) = best?;
        if let Some(entry) = self.tables.get_mut(&name) {
            entry.running = Some("assess".to_string());
            entry.dirty = false;
        }
        Some(name)
    }

    fn next_retry_at(&self) -> Option<Instant> {
        self.tables
            .values()
            .filter(|t| t.dirty && t.running.is_none())
            .filter_map(|t| t.retry_at)
            .min()
    }
}

struct Shared {
    scope: Scope,
    policy: PolicyConfig,
    max_concurrent_jobs: usize,
    shutdown_grace: Duration,
    sessions: SessionManager,
    session_id: Mutex<String>,
    /// All session IDs created by this maintenance service, so concurrent session rotations never
    /// cause our own commits to look like external writes.
    own_sessions: Mutex<HashSet<String>>,
    state: Mutex<SchedulerState>,
    counters: Counters,
    wake: Notify,
    stopping: CancellationToken,
    hard_stop: CancellationToken,
}

impl Shared {
    async fn background_session(&self) -> Result<SessionContext> {
        let id = self
            .session_id
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let ctx = match self
            .sessions
            .get_or_create_session_context(id.clone(), USER_ID.to_string())
            .await
        {
            Ok(ctx) => ctx,
            Err(_) => {
                let fresh = Uuid::new_v4().to_string();
                let next_id = {
                    let mut held = self
                        .session_id
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner);
                    if *held == id {
                        held.clone_from(&fresh);
                        self.own_sessions
                            .lock()
                            .unwrap_or_else(PoisonError::into_inner)
                            .insert(fresh);
                    }
                    held.clone()
                };
                self.sessions
                    .get_or_create_session_context(next_id, USER_ID.to_string())
                    .await
                    .map_err(|e| DataFusionError::External(Box::new(e)))?
            }
        };
        let mut state = ctx.state();
        QueryPolicy {
            background: true,
            ..QueryPolicy::of(state.config())
        }
        .install(state.config_mut());
        Ok(SessionContext::new_with_state(state))
    }
}

struct Commits(Arc<Shared>);

impl CommitObserver for Commits {
    fn committed(&self, commit: &TableCommit<'_>) {
        if self
            .0
            .own_sessions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .contains(commit.session_id)
        {
            return;
        }
        let Some(table) = commit.table else {
            return;
        };
        let Some(catalog) = table.first() else {
            return;
        };
        if !self.0.scope.includes_catalog(catalog) {
            return;
        }
        self.0
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .mark_dirty(table.to_vec());
        self.0.wake.notify_one();
    }
}

/// Coordinator-owned automatic maintenance service.
pub struct MaintenanceService {
    shared: Arc<Shared>,
    _observer: Arc<dyn CommitObserver>,
    task: Mutex<Option<JoinHandle<()>>>,
}

impl MaintenanceService {
    /// Starts background maintenance for the catalogs in `config.scope(catalogs)`.
    pub fn start(
        config: &MaintenanceConfig,
        catalogs: &CatalogConfig,
        sessions: SessionManager,
        commit_observers: &CommitObservers,
        hooks: &MaintenanceHooks,
    ) -> Result<Arc<Self>> {
        let scope = Scope::new(config.scope(catalogs));
        let initial_session = Uuid::new_v4().to_string();
        let mut own_sessions = HashSet::new();
        own_sessions.insert(initial_session.clone());
        let shared = Arc::new(Shared {
            scope,
            policy: PolicyConfig {
                snapshot_max_age: Duration::from_secs(config.snapshot_max_age_secs),
                max_snapshots: config.max_snapshots,
            },
            max_concurrent_jobs: config.max_concurrent_jobs.max(1),
            shutdown_grace: Duration::from_secs(config.shutdown_grace_secs),
            sessions,
            session_id: Mutex::new(initial_session),
            own_sessions: Mutex::new(own_sessions),
            state: Mutex::new(SchedulerState::default()),
            counters: Counters::default(),
            wake: Notify::new(),
            stopping: CancellationToken::new(),
            hard_stop: CancellationToken::new(),
        });
        let observer: Arc<dyn CommitObserver> = Arc::new(Commits(Arc::clone(&shared)));
        commit_observers.add(&observer);
        let handle = tokio::spawn(run_loop(Arc::clone(&shared)));
        let service = Arc::new(Self {
            shared,
            _observer: observer,
            task: Mutex::new(Some(handle)),
        });
        hooks.running.set(Arc::clone(&service));
        info!(
            "table maintenance started for catalogs {:?}",
            service.shared.scope.catalog_names
        );
        Ok(service)
    }

    /// Stops scheduling new work, waits up to `shutdown_grace` for running actions to finish, then
    /// cancels any remaining tasks.
    pub async fn shutdown(&self) {
        self.shared.stopping.cancel();
        self.shared.wake.notify_one();
        let handle = self
            .task
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        let Some(handle) = handle else {
            return;
        };
        let _ = handle.await;
    }

    /// Current maintenance status for HTTP and Prometheus reporting.
    pub fn status(&self) -> ServiceStatus {
        let state = self
            .shared
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let running = state.running_count();
        let tables = state
            .tables
            .iter()
            .map(|(name, entry)| TableStatus {
                table: name.join("."),
                pressure: entry.pressure,
                running: entry.running.clone(),
                debt: entry.debt,
                consecutive_failures: entry.consecutive_failures,
                last_error: entry.last_error.clone(),
            })
            .collect();
        ServiceStatus {
            enabled: true,
            catalogs: self.shared.scope.catalog_names.clone(),
            running,
            tables,
        }
    }

    /// Prometheus counters `(metric_suffix, help, value)`.
    pub fn counters(&self) -> Vec<(&'static str, &'static str, u64)> {
        self.shared.counters.described()
    }

    /// Current backpressure for `table` (`[catalog, db..., table]`).
    pub fn pressure_of(&self, table: &[String]) -> Pressure {
        self.shared
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .tables
            .get(table)
            .map_or(Pressure::None, |entry| entry.pressure)
    }

    /// Triggers an immediate discovery/assessment wakeup (useful in tests).
    #[cfg(test)]
    pub(crate) fn wake_table(&self, table: Vec<String>) {
        self.shared
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .mark_dirty(table);
        self.shared.wake.notify_one();
    }
}

async fn run_loop(shared: Arc<Shared>) {
    let mut workers: JoinSet<()> = JoinSet::new();
    let mut next_discovery = Instant::now();

    loop {
        if shared.stopping.is_cancelled() {
            break;
        }
        let now = Instant::now();
        if now >= next_discovery {
            discover_tables(&shared).await;
            next_discovery = Instant::now() + DISCOVERY_INTERVAL;
        }

        // Dispatch ready tables up to `max_concurrent_jobs`.
        loop {
            let candidate = {
                let mut state = shared.state.lock().unwrap_or_else(PoisonError::into_inner);
                if state.running_count() >= shared.max_concurrent_jobs {
                    None
                } else {
                    state.next_candidate(Instant::now(), shared.policy.max_snapshots)
                }
            };
            let Some(table) = candidate else {
                break;
            };
            let shared = Arc::clone(&shared);
            workers.spawn(async move {
                run_table(&shared, table).await;
            });
        }

        let next_wakeup = {
            let state = shared.state.lock().unwrap_or_else(PoisonError::into_inner);
            match state.next_retry_at() {
                Some(retry) => retry.min(next_discovery),
                None => next_discovery,
            }
        };
        let sleep_dur = next_wakeup.saturating_duration_since(Instant::now());

        tokio::select! {
            () = shared.stopping.cancelled() => break,
            () = shared.wake.notified() => {}
            Some(_) = workers.join_next(), if !workers.is_empty() => {}
            () = tokio::time::sleep(sleep_dur) => {}
        }
    }

    if !workers.is_empty() {
        let drain = async { while workers.join_next().await.is_some() {} };
        if tokio::time::timeout(shared.shutdown_grace, drain)
            .await
            .is_err()
        {
            shared.hard_stop.cancel();
            workers.abort_all();
            while workers.join_next().await.is_some() {}
        }
    }
}

async fn discover_tables(shared: &Shared) {
    if shared.scope.catalog_names.is_empty() {
        return;
    }
    let ctx = match shared.background_session().await {
        Ok(ctx) => ctx,
        Err(error) => {
            warn!("maintenance discovery could not open session: {error}");
            return;
        }
    };
    let mut found: HashSet<Vec<String>> = HashSet::new();
    let mut listed_ok = HashSet::new();
    for catalog in &shared.scope.catalog_names {
        match list_iceberg_tables(&ctx, catalog).await {
            Ok(tables) => {
                listed_ok.insert(catalog.clone());
                for table in tables {
                    if shared.scope.table_enabled(catalog, &table.properties) {
                        found.insert(table.name);
                    }
                }
            }
            Err(error) => {
                warn!("maintenance could not list tables of catalog {catalog}: {error}");
            }
        }
    }
    let mut state = shared.state.lock().unwrap_or_else(PoisonError::into_inner);
    state.tables.retain(|name, entry| {
        if entry.running.is_some() {
            return true;
        }
        let catalog = name.first().map(String::as_str).unwrap_or_default();
        !listed_ok.contains(catalog) || found.contains(name)
    });
    for name in found {
        state.mark_dirty(name);
    }
}

async fn run_table(shared: &Shared, table: Vec<String>) {
    let outcome = execute_one_step(shared, &table).await;
    let mut state = shared.state.lock().unwrap_or_else(PoisonError::into_inner);
    match outcome {
        StepOutcome::Removed => {
            state.tables.remove(&table);
        }
        StepOutcome::Clean => {
            if let Some(entry) = state.tables.get_mut(&table) {
                entry.running = None;
                entry.consecutive_failures = 0;
                entry.last_error = None;
                entry.retry_at = None;
            }
        }
        StepOutcome::Progress => {
            if let Some(entry) = state.tables.get_mut(&table) {
                entry.running = None;
                entry.consecutive_failures = 0;
                entry.last_error = None;
                entry.retry_at = None;
                entry.dirty = true;
            }
        }
        StepOutcome::NoProgress => {
            if let Some(entry) = state.tables.get_mut(&table) {
                entry.running = None;
                entry.consecutive_failures = 0;
                entry.last_error = None;
                entry.retry_at = Some(Instant::now() + NO_PROGRESS_COOLDOWN);
                entry.dirty = true;
            }
        }
        StepOutcome::Conflict => {
            shared.counters.conflicts.fetch_add(1, Ordering::Relaxed);
            if let Some(entry) = state.tables.get_mut(&table) {
                entry.running = None;
                entry.retry_at = Some(Instant::now() + CONFLICT_BACKOFF);
                entry.dirty = true;
            }
        }
        StepOutcome::Failed(message) => {
            shared.counters.failures.fetch_add(1, Ordering::Relaxed);
            warn!("maintenance of {} failed: {message}", table.join("."));
            if let Some(entry) = state.tables.get_mut(&table) {
                entry.running = None;
                entry.consecutive_failures = entry.consecutive_failures.saturating_add(1);
                entry.last_error = Some(message);
                let shift = entry.consecutive_failures.saturating_sub(1).min(8);
                let backoff = FAILURE_BACKOFF_MIN
                    .saturating_mul(1u32 << shift)
                    .min(FAILURE_BACKOFF_MAX);
                entry.retry_at = Some(Instant::now() + backoff);
                entry.dirty = true;
            }
        }
    }
    drop(state);
    shared.wake.notify_one();
}

enum StepOutcome {
    Removed,
    Clean,
    Progress,
    NoProgress,
    Conflict,
    Failed(String),
}

async fn execute_one_step(shared: &Shared, table: &[String]) -> StepOutcome {
    let ctx = match shared.background_session().await {
        Ok(ctx) => ctx,
        Err(error) => return StepOutcome::Failed(error.to_string()),
    };
    let _running = ctx
        .extension::<ActivityTracker>()
        .ok()
        .map(|tracker| tracker.begin_operation());
    let live = match load_live_table(&ctx, table).await {
        Ok(Some(live)) => live,
        Ok(None) => return StepOutcome::Removed,
        Err(error) => return StepOutcome::Failed(error.to_string()),
    };
    let catalog = table.first().map(String::as_str).unwrap_or_default();
    if !shared
        .scope
        .table_enabled(catalog, &live.metadata.properties)
    {
        return StepOutcome::Removed;
    }

    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX));
    let assessment = assess(&live, &shared.policy, now_ms);
    {
        let mut state = shared.state.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(entry) = state.tables.get_mut(table) {
            entry.debt = Some(assessment.debt);
            entry.pressure = assessment.pressure;
            entry.running = assessment.action.as_ref().map(|a| a.kind().to_string());
        }
    }

    let Some(action) = assessment.action else {
        return StepOutcome::Clean;
    };
    if shared.stopping.is_cancelled() {
        return StepOutcome::NoProgress;
    }

    debug!(
        "maintenance running {} on {}",
        action.kind(),
        table.join(".")
    );
    match action {
        Action::Rewrite(rewrite) => run_rewrite(shared, &ctx, &live, rewrite).await,
        Action::ExpireSnapshots {
            older_than_ms,
            retain_last,
        } => {
            let task_ctx = ctx.task_ctx();
            let run = expire_snapshots_direct(
                &task_ctx,
                &live.table_url,
                &live.table_properties,
                Some(&live.lakehouse_table),
                older_than_ms,
                retain_last,
            );
            let result = tokio::select! {
                res = run => res,
                () = shared.hard_stop.cancelled() => return StepOutcome::NoProgress,
            };
            match result {
                Ok(outcome) => {
                    if outcome.expired_snapshots == 0 {
                        return StepOutcome::NoProgress;
                    }
                    shared.counters.expirations.fetch_add(1, Ordering::Relaxed);
                    shared
                        .counters
                        .expired_snapshots
                        .fetch_add(outcome.expired_snapshots, Ordering::Relaxed);
                    let deleted = outcome.deleted_data_files
                        + outcome.deleted_delete_files
                        + outcome.deleted_manifests
                        + outcome.deleted_manifest_lists
                        + outcome.deleted_statistics_files;
                    shared
                        .counters
                        .deleted_files
                        .fetch_add(deleted, Ordering::Relaxed);
                    StepOutcome::Progress
                }
                Err(error) if is_conflict(&error) => StepOutcome::Conflict,
                Err(error) => StepOutcome::Failed(error.to_string()),
            }
        }
    }
}

async fn run_rewrite(
    shared: &Shared,
    ctx: &SessionContext,
    live: &lakeserve_iceberg::live_files::LiveTable,
    rewrite: RewriteAction,
) -> StepOutcome {
    let input_files = rewrite.tasks.len() as u64;
    let planned = plan_direct_rewrite(
        ctx,
        live,
        rewrite.tasks,
        rewrite.target_file_size,
        rewrite.min_file_size,
        rewrite.sort,
        rewrite.remove_dangling_deletes,
    )
    .await;
    let (plan, snapshot_id) = match planned {
        Ok(Some(planned)) => planned,
        Ok(None) => return StepOutcome::Clean,
        Err(error) => return StepOutcome::Failed(error.to_string()),
    };
    let jobs = match ctx.extension::<JobService>() {
        Ok(jobs) => jobs,
        Err(error) => return StepOutcome::Failed(error.to_string()),
    };
    let exec = async {
        let stream = jobs.runner().execute(ctx, plan).await?;
        stream.try_collect::<Vec<_>>().await?;
        Ok::<_, DataFusionError>(())
    };
    let result = tokio::select! {
        res = exec => res,
        () = shared.hard_stop.cancelled() => return StepOutcome::NoProgress,
    };
    match result {
        Ok(()) => {
            let (added_files, removed_deletes) =
                rewrite_snapshot_counts(&ctx.task_ctx(), live, snapshot_id)
                    .await
                    .unwrap_or((0, 0));
            shared.counters.rewrites.fetch_add(1, Ordering::Relaxed);
            shared
                .counters
                .rewritten_files
                .fetch_add(input_files, Ordering::Relaxed);
            shared
                .counters
                .added_files
                .fetch_add(added_files, Ordering::Relaxed);
            shared
                .counters
                .removed_delete_files
                .fetch_add(removed_deletes, Ordering::Relaxed);
            if added_files < input_files || removed_deletes > 0 {
                StepOutcome::Progress
            } else {
                StepOutcome::NoProgress
            }
        }
        Err(error) if is_conflict(&error) => StepOutcome::Conflict,
        Err(error) => StepOutcome::Failed(error.to_string()),
    }
}

fn is_conflict(error: &DataFusionError) -> bool {
    let mut current: &(dyn std::error::Error + 'static) = error;
    loop {
        if current.is::<CommitValidationError>() {
            return true;
        }
        if let Some(DataFusionError::External(inner)) = current.downcast_ref::<DataFusionError>()
            && inner.is::<CommitValidationError>()
        {
            return true;
        }
        match current.source() {
            Some(source) => current = source,
            None => return false,
        }
    }
}

/// `GET /v1/maintenance`: returns the maintenance service's current status as JSON.
pub(crate) mod http {
    use http_body_util::Full;
    use hyper::body::Bytes;
    use hyper::{Response, StatusCode};
    use serde_json::json;

    use super::MaintenanceService;
    use crate::http::json_response;

    pub(crate) fn get(service: Option<&MaintenanceService>) -> Response<Full<Bytes>> {
        let Some(service) = service else {
            return json_response(
                StatusCode::OK,
                json!({
                    "enabled": false,
                    "catalogs": [],
                    "running": 0,
                    "tables": [],
                }),
            );
        };
        let value = serde_json::to_value(service.status())
            .unwrap_or_else(|e| json!({ "error": e.to_string() }));
        json_response(StatusCode::OK, value)
    }
}
