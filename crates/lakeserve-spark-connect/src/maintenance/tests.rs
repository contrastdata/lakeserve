//! Maintenance of the tables of `iceberg_local` warehouses in a temporary directory, through
//! the sessions of a server in this process.

mod compaction;
mod lifecycle;
mod scope;
mod state_read;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use lakeserve_common::actor::ActorSystem;
use lakeserve_common::config::AppConfig;
use lakeserve_common::runtime::RuntimeHandle;
use lakeserve_common_datafusion::session::job::JobRunner;
use lakeserve_execution::job_runner::LocalJobRunner;
use lakeserve_iceberg::commit_observer::CommitObservers;
use lakeserve_maintenance::{
    MaintenanceConfig, PolicyConfig, RunRecord, RunResult, SchedulerConfig, TableId,
};
use lakeserve_session::error::SessionResult;
use lakeserve_session::runtime::ServerResources;
use lakeserve_session::session_factory::SessionJobRunnerFactory;
use lakeserve_session::session_manager::SessionManager;
use serde_json::Value;
use tempfile::TempDir;
use tokio::runtime::Handle;
use tokio::sync::watch;
use uuid::Uuid;

use super::backend::{CONFLICTS, Pause, Scope, SessionBackend};
use super::{MaintenanceService, TableStatus};
use crate::server::SparkConnectServer;
use crate::session_manager::create_spark_session_manager;
use crate::testing::init_test_telemetry;

/// The longest a test waits for maintenance to do something.
const WAIT: Duration = Duration::from_secs(180);

struct LocalJobs;

impl SessionJobRunnerFactory for LocalJobs {
    fn create(&self, session_id: String) -> SessionResult<Box<dyn JobRunner>> {
        Ok(Box::new(LocalJobRunner::new(session_id)))
    }
}

/// A server without endpoints: its sessions, over two warehouses of its own, the catalogs
/// `local`, which is the default, and `other`.
struct Engine {
    _dir: Arc<TempDir>,
    server: SparkConnectServer,
    sessions: SessionManager,
    commits: Arc<CommitObservers>,
    session: String,
    _system: ActorSystem,
}

impl Engine {
    fn new() -> Self {
        Self::over(Arc::new(tempfile::tempdir().unwrap()))
    }

    /// A server over the warehouses in `dir`, as after a restart.
    fn over(dir: Arc<TempDir>) -> Self {
        let warehouse = |name: &str| {
            let warehouse = dir.path().join(name);
            std::fs::create_dir_all(warehouse.join("default")).unwrap();
            format!(
                "{{name={name:?}, type=\"iceberg_local\", warehouse={:?}}}",
                warehouse.to_str().unwrap()
            )
        };
        let defaults = [
            (
                "catalog.list",
                format!("[{}, {}]", warehouse("local"), warehouse("other")),
            ),
            ("catalog.default_catalog", "local".to_string()),
        ];
        let figment =
            AppConfig::figment("LAKESERVE_MAINTENANCE_TEST_", &[], &defaults, None).unwrap();
        let config = Arc::new(AppConfig::from_figment(&figment).unwrap());
        init_test_telemetry(&config).unwrap();
        let commits = Arc::<CommitObservers>::default();
        let mut system = ActorSystem::new();
        let sessions = create_spark_session_manager(
            config,
            RuntimeHandle::new(Handle::current(), Handle::current()),
            ServerResources {
                commit_observers: Arc::clone(&commits),
                ..Default::default()
            },
            Box::new(LocalJobs),
            &mut system,
        )
        .unwrap();
        let server = SparkConnectServer::new(
            sessions.clone(),
            Arc::new(|_| Box::pin(async { Ok(Box::new(()) as Box<dyn Send + Sync>) })),
            Arc::default(),
        );
        Self {
            _dir: dir,
            server,
            sessions,
            commits,
            session: Uuid::new_v4().to_string(),
            _system: system,
        }
    }

    /// Runs a statement and returns its rows, the values of each joined by `|`.
    async fn sql(&self, sql: &str) -> Vec<String> {
        self.try_sql(sql)
            .await
            .unwrap_or_else(|error| panic!("{sql}: {error}"))
    }

    async fn try_sql(&self, sql: &str) -> Result<Vec<String>, String> {
        self.sql_in(&self.session, sql).await
    }

    /// Runs a statement in the session `session`.
    async fn sql_in(&self, session: &str, sql: &str) -> Result<Vec<String>, String> {
        let table = crate::http::run_sql(&self.server, session, sql.to_string(), None)
            .await
            .map_err(|status| status.message().to_string())?;
        Ok(table
            .rows
            .iter()
            .map(|row| {
                row.iter()
                    .map(|value| match value {
                        Value::String(text) => text.clone(),
                        _ => "NULL".to_string(),
                    })
                    .collect::<Vec<_>>()
                    .join("|")
            })
            .collect())
    }

    /// Runs a statement that changes rows, again while its commit loses to another, as a
    /// client does. Returns how often it lost.
    async fn dml(&self, sql: &str) -> u32 {
        let mut lost = 0;
        loop {
            match self.try_sql(sql).await {
                Ok(_) => return lost,
                Err(error) if lost < 20 && CONFLICTS.iter().any(|c| error.contains(c)) => {
                    lost += 1;
                }
                Err(error) => panic!("{sql}: {error}"),
            }
        }
    }

    /// The one number that a query returns.
    async fn number(&self, sql: &str) -> u64 {
        let rows = self.sql(sql).await;
        rows[0].parse().unwrap_or_else(|_| panic!("{sql}: {rows:?}"))
    }

    /// The live data files of a table.
    async fn data_files(&self, table: &str) -> u64 {
        self.number(&format!(
            "SELECT count(*) FROM {table}.files WHERE content = 0"
        ))
        .await
    }

    /// The live delete files of a table.
    async fn delete_files(&self, table: &str) -> u64 {
        self.number(&format!(
            "SELECT count(*) FROM {table}.files WHERE content <> 0"
        ))
        .await
    }

    /// The most live data files that one partition of a table has.
    async fn most_data_files_of_a_partition(&self, table: &str) -> u64 {
        self.number(&format!(
            "SELECT coalesce(max(files), 0) FROM (SELECT count(*) AS files FROM {table}.files \
             WHERE content = 0 GROUP BY partition)"
        ))
        .await
    }

    async fn snapshots(&self, table: &str) -> u64 {
        self.number(&format!("SELECT count(*) FROM {table}.snapshots"))
            .await
    }

    /// Maintenance of the tables of `local`, at the pace of [`quick`].
    fn maintenance(&self) -> Arc<MaintenanceService> {
        self.maintenance_with(quick(), local())
    }

    fn maintenance_with(&self, config: MaintenanceConfig, scope: Scope) -> Arc<MaintenanceService> {
        MaintenanceService::start_with(config, scope, self.sessions.clone(), &self.commits).unwrap()
    }

    /// Maintenance of the tables of `local` whose every action is held once it is planned,
    /// from the first: see [`hold`].
    fn held_maintenance(
        &self,
        config: MaintenanceConfig,
    ) -> (
        Arc<MaintenanceService>,
        watch::Sender<bool>,
        watch::Receiver<Vec<String>>,
    ) {
        let backend = Arc::new(SessionBackend::new(self.sessions.clone(), local()));
        let (release, holding) = hold(&backend.pauses.before_run);
        let maintenance = MaintenanceService::start_over(backend, config, &self.commits).unwrap();
        (maintenance, release, holding)
    }
}

/// The stack of each thread of a server, which planning needs in a debug build.
const STACK: usize = 8 << 20;

/// Runs a test on a runtime whose threads have the stacks of a server's.
fn on_server<F: Future<Output = ()>>(test: impl FnOnce() -> F + Send + 'static) {
    let thread = std::thread::Builder::new()
        .stack_size(STACK)
        .spawn(move || {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(4)
                .thread_stack_size(STACK)
                .enable_all()
                .build()
                .unwrap()
                .block_on(test());
        })
        .unwrap();
    if let Err(panic) = thread.join() {
        std::panic::resume_unwind(panic);
    }
}

/// The scope that `maintenance.catalogs` gives by default here: every table of `local`.
fn local() -> Scope {
    Scope::new(vec![("local".to_string(), true)])
}

/// Thresholds that a few tiny files pass, and a scheduler that looks often: eight small files
/// of a partition are merged, a partition is settled after two seconds, and a table keeps
/// its newest twenty snapshots and what is younger than five seconds.
fn quick() -> MaintenanceConfig {
    MaintenanceConfig {
        policy: PolicyConfig {
            l0_soft_files: 8,
            hard_small_files: 64,
            settle_after: Duration::from_secs(2),
            max_snapshots: 20,
            snapshot_grace: Duration::from_secs(5),
            soft_expirable_snapshots: 5,
            ..PolicyConfig::default()
        },
        scheduler: SchedulerConfig {
            sweep_interval: Duration::from_millis(250),
            idle_recheck_interval: Duration::from_millis(500),
            min_check_interval: Duration::from_millis(20),
            backoff_base: Duration::from_millis(20),
            backoff_max: Duration::from_millis(500),
            shutdown_grace: Duration::from_secs(30),
            recent_runs: 256,
            jitter_seed: Some(7),
            ..SchedulerConfig::default()
        },
    }
}

fn table(name: &str) -> TableId {
    TableId::new("local", ["default"], name)
}

/// Waits until `check` holds, and fails with `what` and what `check` last said if it does
/// not within [`WAIT`].
async fn until<F, T>(what: &str, mut check: F)
where
    F: AsyncFnMut() -> Result<T, String>,
{
    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        match check().await {
            Ok(_) => return,
            Err(last) => {
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "waited for {what}: {last}"
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    }
}

impl MaintenanceService {
    /// The status of a table that maintenance lists.
    fn table(&self, table: &TableId) -> Option<TableStatus> {
        self.status().table(table).cloned()
    }

    /// Waits until maintenance lists the table and has read its state.
    async fn lists(&self, table: &TableId) {
        until("the table to be listed", async || {
            match self.table(table) {
                Some(status) if status.checked_at_ms.is_some() => Ok(()),
                status => Err(format!("{status:?}")),
            }
        })
        .await;
    }

    /// The runs of a table that the status still holds, newest first.
    fn runs(&self, table: &TableId) -> Vec<RunRecord> {
        self.table(table)
            .map(|status| status.recent_runs)
            .unwrap_or_default()
    }

    /// Holds every action from now on once it is planned: see [`hold`].
    fn hold(&self) -> (watch::Sender<bool>, watch::Receiver<Vec<String>>) {
        hold(&self.backend.pauses.before_run)
    }
}

/// Holds every action that comes to `at` from now on, until the returned sender sends `true`
/// or is dropped. The receiver is told the statements that are held.
fn hold(at: &Mutex<Option<Pause>>) -> (watch::Sender<bool>, watch::Receiver<Vec<String>>) {
    let (release, released) = watch::channel(false);
    let (held, holding) = watch::channel(vec![]);
    let pause: Pause = Arc::new(move |sql| {
        let mut released = released.clone();
        held.send_modify(|held| held.push(sql));
        Box::pin(async move {
            let _ = released.wait_for(|released| *released).await;
        })
    });
    *at.lock().unwrap() = Some(pause);
    (release, holding)
}

/// Waits until a rewrite of data files is held.
async fn held_rewrite(holding: &mut watch::Receiver<Vec<String>>) {
    tokio::time::timeout(
        WAIT,
        holding.wait_for(|held| held.iter().any(|sql| sql.contains("rewrite_data_files"))),
    )
    .await
    .unwrap()
    .unwrap();
}

/// Whether a run committed.
fn committed(run: &RunRecord) -> bool {
    matches!(run.result, RunResult::Done(_) | RunResult::NoProgress(_))
}
