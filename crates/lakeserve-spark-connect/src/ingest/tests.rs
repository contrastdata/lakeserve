//! Ingest into the tables of an `iceberg_local` warehouse in a temporary directory, through the
//! sessions of a server in this process.

mod crash;
mod publish;
mod tables;

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use datafusion::arrow::array::RecordBatch;
use lakeserve_common::actor::ActorSystem;
use lakeserve_common::config::AppConfig;
use lakeserve_common::runtime::RuntimeHandle;
use lakeserve_common_datafusion::session::job::JobRunner;
use lakeserve_execution::job_runner::LocalJobRunner;
use lakeserve_ingest::{IngestConfig, Receipt};
use lakeserve_session::error::SessionResult;
use lakeserve_session::session_factory::SessionJobRunnerFactory;
use lakeserve_session::session_manager::SessionManager;
use serde_json::Value;
use tempfile::TempDir;
use tokio::runtime::Handle;
use uuid::Uuid;

use super::{IngestHooks, IngestService, Limits, Rows, TableState};
use crate::server::SparkConnectServer;
use crate::session_manager::create_spark_session_manager;
use crate::testing::init_test_telemetry;

/// The longest a test waits for a publication.
const WAIT: Duration = Duration::from_secs(60);

struct LocalJobs;

impl SessionJobRunnerFactory for LocalJobs {
    fn create(&self, session_id: String) -> SessionResult<Box<dyn JobRunner>> {
        Ok(Box::new(LocalJobRunner::new(session_id)))
    }
}

/// A server without endpoints: its sessions, over a warehouse and a journal directory of its
/// own.
struct Engine {
    dir: TempDir,
    server: SparkConnectServer,
    sessions: SessionManager,
    session: String,
    _system: ActorSystem,
}

impl Engine {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let warehouse = dir.path().join("warehouse");
        std::fs::create_dir_all(warehouse.join("default")).unwrap();
        let defaults = [
            (
                "catalog.list",
                format!(
                    "[{{name=\"local\", type=\"iceberg_local\", warehouse={:?}}}]",
                    warehouse.to_str().unwrap()
                ),
            ),
            ("catalog.default_catalog", "local".to_string()),
        ];
        let figment = AppConfig::figment("LAKESERVE_INGEST_TEST_", &[], &defaults, None).unwrap();
        let config = Arc::new(AppConfig::from_figment(&figment).unwrap());
        init_test_telemetry(&config).unwrap();
        let mut system = ActorSystem::new();
        let sessions = create_spark_session_manager(
            config,
            RuntimeHandle::new(Handle::current(), Handle::current()),
            Default::default(),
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
            dir,
            server,
            sessions,
            session: Uuid::new_v4().to_string(),
            _system: system,
        }
    }

    fn journals(&self) -> PathBuf {
        self.dir.path().join("ingest")
    }

    /// Runs a statement and returns its rows, the values of each joined by `|`.
    async fn sql(&self, sql: &str) -> Vec<String> {
        self.try_sql(sql)
            .await
            .unwrap_or_else(|error| panic!("{sql}: {error}"))
    }

    async fn try_sql(&self, sql: &str) -> Result<Vec<String>, String> {
        let table = crate::http::run_sql(&self.server, &self.session, sql.to_string(), None)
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

    /// The settings of ingest in the tests: a publication a tenth of a second after an append.
    fn config(&self) -> IngestConfig {
        let mut config = IngestConfig::new(self.journals());
        config.publish_age = Duration::from_millis(100);
        config.min_commit_interval = Duration::from_millis(10);
        config.retry_backoff_min = Duration::from_millis(50);
        config.retry_backoff_max = Duration::from_millis(500);
        config
    }

    async fn ingest(&self) -> Arc<IngestService> {
        self.ingest_with(self.config(), &IngestHooks::default())
            .await
    }

    async fn ingest_with(&self, config: IngestConfig, hooks: &IngestHooks) -> Arc<IngestService> {
        let limits = Limits {
            max_request_bytes: 1 << 20,
            max_wait: WAIT,
        };
        IngestService::start_with(config, limits, self.sessions.clone(), hooks)
            .await
            .unwrap()
    }
}

impl IngestService {
    /// Appends the lines of JSON and returns the receipt.
    async fn json(&self, table: &str, lines: &str) -> Receipt {
        self.append(table, Rows::Ndjson(lines.as_bytes()))
            .await
            .unwrap_or_else(|error| panic!("{lines}: {error}"))
            .1
    }

    /// Appends the lines of JSON and waits until the table holds them.
    async fn json_published(&self, table: &str, lines: &str) -> Receipt {
        let (id, receipt) = self
            .append(table, Rows::Ndjson(lines.as_bytes()))
            .await
            .unwrap_or_else(|error| panic!("{lines}: {error}"));
        assert!(
            self.wait_published(&id, receipt.sequence, WAIT)
                .await
                .unwrap(),
            "{:?}",
            self.status()
        );
        receipt
    }

    /// Waits until every table has published all that it accepted.
    async fn drained(&self) {
        let deadline = tokio::time::Instant::now() + WAIT;
        loop {
            let status = self.status();
            if status.iter().all(|table| {
                table.state == TableState::Active
                    && table.published_sequence == table.accepted_sequence
            }) {
                return;
            }
            assert!(tokio::time::Instant::now() < deadline, "{status:?}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

/// Memory and journal bounds that the settings accept start ingest: the largest append follows
/// from them instead of refusing a `max_buffered_bytes` below twice an internal 64 MiB.
#[test]
fn the_largest_append_fits_the_bounds_a_user_sets() {
    let figment = AppConfig::figment("LAKESERVE_INGEST_TEST_", &[], &[], None).unwrap();
    let mut settings = AppConfig::from_figment(&figment).unwrap().ingest;
    for (buffered, journal) in [
        (256 << 20, 4 << 30),
        (64 << 20, 4 << 30),
        (32 << 20, 48 << 20),
        (1 << 20, 4 << 30),
        (256 << 20, 1 << 20),
    ] {
        settings.max_buffered_bytes = buffered;
        settings.max_journal_bytes = journal;
        let config = super::journal_config(&settings, "journals");
        assert!(
            config.validate().is_ok(),
            "max_buffered_bytes {buffered}, max_journal_bytes {journal}: {:?}",
            config.validate()
        );
        assert!(config.max_append_bytes <= buffered / 2 && config.max_append_bytes <= journal / 2);
    }
}
