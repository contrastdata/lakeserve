//! Automatic maintenance of Iceberg tables: the server's side of `lakeserve-maintenance`.
//!
//! The scheduler of that crate decides when a table's small files are merged, its old
//! snapshots expired and its manifests rewritten. Here it gets its tables and runs its work:
//! [`backend`] lists the tables of the catalogs in scope, reads a table's state from its
//! current snapshot, and runs each action as a `CALL` of an Iceberg procedure in a session of
//! the server, at the priority of background queries. The commits of every session reach the
//! scheduler through the server's [`CommitObservers`], and ingest reads each table's
//! pressure through [`RunningMaintenance::gate`].
//!
//! Only a coordinator runs this: a worker has no endpoints and so no scheduler, and the
//! actions it takes part in are planned like any statement's.

mod backend;
pub(crate) mod http;
mod sql;
mod state;
#[cfg(test)]
#[expect(clippy::unwrap_used, clippy::panic)]
mod tests;

use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::{Duration, Instant};

use lakeserve_common::config::{CatalogConfig, MaintenanceConfig as MaintenanceSettings};
use lakeserve_iceberg::commit_observer::{
    CommitObserver, CommitObservers, TableCommit, TableCommitKind,
};
use lakeserve_ingest::PublishGate;
use lakeserve_maintenance::{
    MaintenanceConfig, MaintenanceError, PolicyConfig, Pressure, PressureHandle, Scheduler,
    SchedulerConfig, SystemClock, TableId,
};
pub use lakeserve_maintenance::{MetricsSnapshot, Status, TableStatus};
use lakeserve_session::session_manager::SessionManager;

use self::backend::{Known, Scope, SessionBackend, table_id};
pub use self::state::ENABLED_PROPERTY;

/// How often a commit to a table that maintenance does not know makes it list its tables
/// again, per table.
const NEW_TABLE_INTERVAL: Duration = Duration::from_secs(60);

/// The most tables whose last such listing is remembered.
const MAX_ASKED: usize = 4096;

/// What maintenance shares with the rest of the server.
#[derive(Clone, Default)]
pub struct MaintenanceHooks {
    /// Where the service is found once it runs, by what reports on it and by ingest.
    pub running: Arc<RunningMaintenance>,
}

/// The maintenance service of a server, once the server has started it.
#[derive(Default)]
pub struct RunningMaintenance(OnceLock<Arc<MaintenanceService>>);

impl RunningMaintenance {
    pub fn get(&self) -> Option<&Arc<MaintenanceService>> {
        self.0.get()
    }

    /// The gate that holds ingest's publication to a table back while the table's
    /// maintenance is far behind. It can be made before the service starts and is open until
    /// then, for a server without maintenance, and once the service has stopped. It is asked
    /// with the table's name: its catalog, the levels of its database and the table.
    pub fn gate(self: &Arc<Self>) -> Arc<dyn PublishGate> {
        Arc::new(Gate(Arc::clone(self)))
    }
}

struct Gate(Arc<RunningMaintenance>);

impl PublishGate for Gate {
    fn pressure(&self, table: &lakeserve_ingest::TableId) -> lakeserve_ingest::Pressure {
        let pressure = match (self.0.get(), table_id(table.parts())) {
            (Some(service), Some(table)) => service.pressure.get(&table),
            _ => Pressure::None,
        };
        match pressure {
            Pressure::None => lakeserve_ingest::Pressure::None,
            Pressure::Soft => lakeserve_ingest::Pressure::Soft,
            Pressure::Hard => lakeserve_ingest::Pressure::Hard,
            Pressure::Stop => lakeserve_ingest::Pressure::Stop,
        }
    }
}

/// Tells the scheduler of the commits of the server's sessions.
struct Commits {
    scheduler: Scheduler,
    scope: Scope,
    known: Arc<Known>,
    /// When a commit to a table that is not maintained last made the scheduler list its
    /// tables again.
    asked: Mutex<HashMap<TableId, Instant>>,
}

impl CommitObserver for Commits {
    fn committed(&self, commit: &TableCommit<'_>) {
        let Some(table) = commit.table.and_then(table_id) else {
            return;
        };
        let Some(by_default) = self.scope.by_default(&table.catalog) else {
            return;
        };
        if self.known.lists(&table) {
            match commit.kind {
                TableCommitKind::Write => self.scheduler.notify_commit(
                    &table,
                    commit.added_data_files,
                    commit.added_data_bytes,
                ),
                // The scheduler reads a table again after its own action.
                _ if self.known.is_own_session(commit.session_id) => {}
                _ => self.scheduler.notify_commit(&table, 0, 0),
            }
            return;
        }
        // A table that was created since the last listing, unless it opted out: one of a
        // catalog whose tables must opt in is found by the next sweep.
        if !by_default {
            return;
        }
        let now = Instant::now();
        {
            let mut asked = self.asked.lock().unwrap_or_else(PoisonError::into_inner);
            if asked
                .get(&table)
                .is_some_and(|last| now.duration_since(*last) < NEW_TABLE_INTERVAL)
            {
                return;
            }
            if asked.len() >= MAX_ASKED {
                asked.clear();
            }
            asked.insert(table.clone(), now);
        }
        self.scheduler.request_check(&table);
    }
}

/// The policy and the pace that the server's settings ask for.
pub(crate) fn maintenance_config(settings: &MaintenanceSettings) -> MaintenanceConfig {
    let policy = PolicyConfig::default();
    let scheduler = SchedulerConfig::default();
    MaintenanceConfig {
        policy: PolicyConfig {
            l0_soft_files: settings.l0_soft_files,
            hard_small_files: settings.hard_small_files,
            max_rewrite_files: settings.max_rewrite_files,
            max_rewrite_bytes: settings.max_rewrite_bytes,
            delete_ratio_percent: settings.delete_ratio_percent,
            delete_file_threshold: settings.delete_file_threshold,
            settle_after: Duration::from_secs(settings.settle_after_secs),
            snapshot_max_age: Duration::from_secs(settings.snapshot_max_age_secs),
            max_snapshots: settings.max_snapshots,
            snapshot_grace: Duration::from_secs(settings.snapshot_grace_secs),
            soft_expirable_snapshots: settings.soft_expirable_snapshots,
            hard_expirable_snapshots: policy
                .hard_expirable_snapshots
                .max(settings.soft_expirable_snapshots),
            ..policy
        },
        scheduler: SchedulerConfig {
            max_concurrent_jobs: settings.max_concurrent_jobs,
            side_passes: settings.side_passes,
            sweep_interval: Duration::from_millis(settings.sweep_interval_ms),
            idle_recheck_interval: Duration::from_secs(settings.idle_recheck_interval_secs),
            min_check_interval: Duration::from_millis(settings.min_check_interval_ms),
            backoff_base: Duration::from_millis(settings.backoff_base_ms),
            backoff_max: Duration::from_secs(settings.backoff_max_secs),
            shutdown_grace: Duration::from_secs(settings.shutdown_grace_secs),
            ..scheduler
        },
    }
}

/// Maintenance of the Iceberg tables of a server's catalogs.
pub struct MaintenanceService {
    scheduler: Scheduler,
    pressure: PressureHandle,
    backend: Arc<SessionBackend>,
    /// What the server's commit observers call, which hold it for as long as this does.
    _commits: Arc<dyn CommitObserver>,
}

impl MaintenanceService {
    /// Starts maintenance of the tables that `settings` put in scope among `catalogs`, on
    /// the current runtime: it works through sessions of `sessions`, learns of their commits
    /// from `commits`, and is found in `hooks` from then on.
    pub fn start(
        settings: &MaintenanceSettings,
        catalogs: &CatalogConfig,
        sessions: SessionManager,
        commits: &CommitObservers,
        hooks: &MaintenanceHooks,
    ) -> Result<Arc<Self>, MaintenanceError> {
        let service = Self::start_with(
            maintenance_config(settings),
            Scope::new(settings.scope(catalogs)),
            sessions,
            commits,
        )?;
        // A server starts its maintenance once.
        let _ = hooks.running.0.set(Arc::clone(&service));
        Ok(service)
    }

    pub(crate) fn start_with(
        config: MaintenanceConfig,
        scope: Scope,
        sessions: SessionManager,
        commits: &CommitObservers,
    ) -> Result<Arc<Self>, MaintenanceError> {
        let backend = Arc::new(SessionBackend::new(sessions, scope));
        Self::start_over(backend, config, commits)
    }

    /// Starts maintenance through `backend`.
    fn start_over(
        backend: Arc<SessionBackend>,
        config: MaintenanceConfig,
        commits: &CommitObservers,
    ) -> Result<Arc<Self>, MaintenanceError> {
        let scheduler = Scheduler::start(Arc::clone(&backend) as _, config, Arc::new(SystemClock))?;
        let observer: Arc<dyn CommitObserver> = Arc::new(Commits {
            scheduler: scheduler.clone(),
            scope: backend.scope().clone(),
            known: Arc::clone(backend.known()),
            asked: Mutex::default(),
        });
        commits.add(&observer);
        Ok(Arc::new(Self {
            pressure: scheduler.pressure(),
            scheduler,
            backend,
            _commits: observer,
        }))
    }

    /// Every maintained table's debt, pressure, latest runs and counters.
    pub fn status(&self) -> Status {
        self.scheduler.status()
    }

    pub fn metrics(&self) -> MetricsSnapshot {
        self.scheduler.metrics()
    }

    /// Each table's pressure, which reads none once maintenance has stopped.
    pub fn pressure(&self) -> PressureHandle {
        self.pressure.clone()
    }

    /// The catalogs whose tables are maintained.
    pub fn catalogs(&self) -> Vec<String> {
        self.backend
            .scope()
            .catalogs()
            .map(str::to_string)
            .collect()
    }

    /// The counters of maintenance since the server started, all tables together: each with
    /// its name and what it counts.
    pub fn counters(&self) -> Vec<(&'static str, &'static str, u64)> {
        let metrics = self.metrics();
        vec![
            ("state_reads", "Table states read.", metrics.state_reads),
            (
                "state_read_failures",
                "Table states that could not be read.",
                metrics.state_read_failures,
            ),
            (
                "table_list_failures",
                "Listings of the tables under maintenance that failed.",
                metrics.table_list_failures,
            ),
            (
                "actions_started",
                "Maintenance actions started.",
                metrics.actions_started,
            ),
            (
                "actions_succeeded",
                "Maintenance actions that committed.",
                metrics.actions_succeeded,
            ),
            (
                "actions_failed",
                "Maintenance actions that failed, conflicts aside.",
                metrics.actions_failed,
            ),
            (
                "conflicts",
                "Maintenance actions that lost to a concurrent change of their table.",
                metrics.conflicts,
            ),
            (
                "stalls",
                "Maintenance actions that committed without lowering their table's debt.",
                metrics.stalls,
            ),
            (
                "rewritten_data_files",
                "Data files that maintenance replaced.",
                metrics.rewritten_data_files,
            ),
            (
                "added_data_files",
                "Data files that maintenance wrote.",
                metrics.added_data_files,
            ),
            (
                "rewritten_bytes",
                "Bytes of the data files that maintenance replaced.",
                metrics.rewritten_bytes,
            ),
            (
                "removed_delete_files",
                "Delete files that maintenance removed.",
                metrics.removed_delete_files,
            ),
            (
                "expired_snapshots",
                "Snapshots that maintenance expired.",
                metrics.expired_snapshots,
            ),
            (
                "rewritten_manifests",
                "Manifests that maintenance replaced.",
                metrics.rewritten_manifests,
            ),
            (
                "notified_commits",
                "Commits to maintained tables that the server's sessions made.",
                metrics.notified_commits,
            ),
            (
                "notified_files",
                "Data files that those commits added.",
                metrics.notified_files,
            ),
            (
                "notified_bytes",
                "Bytes of the data files that those commits added.",
                metrics.notified_bytes,
            ),
            (
                "hard_pressure_raised",
                "Times a table's debt passed a hard threshold.",
                metrics.hard_pressure_raised,
            ),
            (
                "stop_pressure_raised",
                "Times a table's debt passed a hard threshold many times over, which stops ingest.",
                metrics.stop_pressure_raised,
            ),
            (
                "side_actions_started",
                "Merges of small files started beside a running action of the same table.",
                metrics.side_actions_started,
            ),
        ]
    }

    /// Stops maintenance: no new action starts, and a running one gets
    /// `maintenance.shutdown_grace_secs` to commit. One that takes longer is stopped as a
    /// cancelled statement is: it deletes the files it wrote, unless its commit is under way,
    /// and leaves the table as it was or as its commit made it.
    pub async fn shutdown(&self) {
        self.scheduler.shutdown().await;
    }
}
