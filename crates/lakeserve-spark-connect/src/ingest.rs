//! Buffered ingest in the server: `POST /v1/ingest` appends rows to a table's journal
//! ([`lakeserve_ingest`]) and answers once they are durable there, and a publisher per table
//! commits them to the Iceberg table through a session, about once a second.
//!
//! [`IngestService`] is what the HTTP endpoint calls. [`sink`] holds how a publication becomes
//! one Iceberg commit that also records how far the journal is published, and [`http`] the
//! requests and responses.
//!
//! A table that is dropped while its journal holds rows loses them: the service finds that the
//! table is gone, or is another table of the same name, and deletes the journal with a line in
//! the log. A drop through this server is told to the service as it happens ([`fence`]): no
//! request is acknowledged into a table that such a drop took away before the acknowledgement.

mod fence;
pub(crate) mod http;
mod sink;
#[cfg(test)]
#[expect(clippy::unwrap_used, clippy::panic)]
mod tests;

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, OnceLock, PoisonError, Weak};
use std::time::Duration;

use datafusion::arrow::array::RecordBatch;
use futures::future::BoxFuture;
use lakeserve_catalog::manager::drops::{DropListener, DroppedName};
use lakeserve_common::config::{IngestConfig as IngestSettings, IngestSync};
use lakeserve_ingest::{Ingest, IngestConfig, SyncMode};
pub use lakeserve_ingest::{
    IngestError, MetricsSnapshot, OpenGate, Pressure, PublishGate, Receipt, TableId, TableState,
    TableStatus,
};
use lakeserve_memory::{Area, InArea};
use lakeserve_session::session_manager::SessionManager;
use lakeserve_sql_analyzer::expression::from_ast_object_name;
use lakeserve_sql_analyzer::parser::parse_object_name;
use tokio::task::JoinHandle;
use tokio::time::Instant;

use self::fence::DropFence;
pub use self::sink::{CommitObserver, SEQUENCE_PROPERTY};
use self::sink::{SessionSink, display_name, table_name};

/// How long the table that a name resolved to is used for the name without asking its catalog.
/// A drop through this server ends it at once; a drop by another engine is seen once it has
/// passed.
const NAME_MAX_AGE: Duration = Duration::from_secs(1);

/// How often the service looks for tables that are gone among those whose ingest is failing,
const REAP_INTERVAL: Duration = Duration::from_secs(2);

/// and after how many such looks it looks at all tables.
const REAP_ALL_EVERY: u64 = 30;

/// What ingest takes from the rest of the server.
#[derive(Clone)]
pub struct IngestHooks {
    /// Holds publication to a table back while its maintenance is behind. It is asked with the
    /// table's name: its catalog, database and table.
    pub gate: Arc<dyn PublishGate>,
    /// Told of each commit of ingest.
    pub observer: Option<CommitObserver>,
    /// Where the service is found once it runs, by what reports on it.
    pub running: Arc<RunningIngest>,
}

impl Default for IngestHooks {
    fn default() -> Self {
        Self {
            gate: Arc::new(OpenGate),
            observer: None,
            running: Arc::default(),
        }
    }
}

/// The ingest service of a server, once the server has started it.
#[derive(Default)]
pub struct RunningIngest(OnceLock<Arc<IngestService>>);

impl RunningIngest {
    pub fn get(&self) -> Option<&Arc<IngestService>> {
        self.0.get()
    }
}

/// The limits of the HTTP endpoint, which the journal does not know.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Limits {
    /// The largest request body.
    pub max_request_bytes: usize,
    /// The longest a request waits for its rows to be published.
    pub max_wait: Duration,
}

/// A request body.
pub(crate) enum Rows<'a> {
    /// Newline-delimited JSON objects, decoded against the table's schema.
    Ndjson(&'a [u8]),
    /// An Arrow IPC stream.
    ArrowStream(&'a [u8]),
    #[cfg_attr(not(test), expect(dead_code))]
    Batches(Vec<RecordBatch>),
}

/// The configuration of the journals and publishers that `settings` give, with the journals in
/// `directory`. The largest append follows from the limits a user sets: one append fills at most
/// half of a table's journal and half of its memory.
fn journal_config(settings: &IngestSettings, directory: &str) -> IngestConfig {
    let mut config = IngestConfig::new(PathBuf::from(directory));
    config.sync = match settings.sync {
        IngestSync::Group => SyncMode::Group,
        IngestSync::Interval => {
            SyncMode::Interval(Duration::from_millis(settings.sync_interval_ms))
        }
        IngestSync::Off => SyncMode::Off,
    };
    config.publish_rows = settings.publish_rows;
    config.publish_bytes = settings.publish_bytes;
    config.publish_age = Duration::from_millis(settings.publish_interval_ms);
    config.max_publish_bytes = config.max_publish_bytes.max(settings.publish_bytes);
    config.throttled_publish_age =
        Duration::from_millis(settings.throttled_publish_interval_ms).max(config.publish_age);
    config.min_commit_interval = config.min_commit_interval.min(config.publish_age);
    config.max_commits_per_second = settings.max_commits_per_second;
    config.max_journal_bytes = settings.max_journal_bytes;
    config.max_append_bytes = config
        .max_append_bytes
        .min(settings.max_journal_bytes / 2)
        .min(settings.max_buffered_bytes / 2)
        .max(1);
    config.max_buffered_bytes = settings.max_buffered_bytes;
    config.max_publish_lag = Duration::from_millis(settings.max_publish_lag_ms);
    config.shutdown_timeout = Duration::from_secs(settings.shutdown_timeout_secs);
    config
}

/// Ingest into the Iceberg tables of a server's catalogs.
pub struct IngestService {
    ingest: Ingest,
    sink: Arc<SessionSink>,
    /// The tables that names of requests resolved to, when, and at which generation of the
    /// fence.
    names: Mutex<HashMap<Vec<String>, (TableId, Instant, u64)>>,
    /// Keeps appends and the drops of this server apart.
    fence: Arc<DropFence>,
    limits: Limits,
    reaper: Mutex<Option<JoinHandle<()>>>,
}

impl IngestService {
    /// Starts ingest as `settings` say, publishing through sessions of `sessions`. The tables
    /// whose journals hold rows from an earlier run are published at once.
    pub async fn start(
        settings: &IngestSettings,
        sessions: SessionManager,
        hooks: IngestHooks,
    ) -> Result<Arc<Self>, IngestError> {
        let Some(directory) = &settings.directory else {
            return Err(IngestError::Config(
                "ingest.directory is not set".to_string(),
            ));
        };
        let config = journal_config(settings, directory);
        let limits = Limits {
            max_request_bytes: usize::try_from(settings.max_request_bytes).unwrap_or(usize::MAX),
            max_wait: Duration::from_millis(settings.max_wait_ms),
        };
        let service = Self::start_with(config, limits, sessions, &hooks).await?;
        log::info!("ingest journals in {directory}");
        Ok(service)
    }

    pub(crate) async fn start_with(
        config: IngestConfig,
        limits: Limits,
        sessions: SessionManager,
        hooks: &IngestHooks,
    ) -> Result<Arc<Self>, IngestError> {
        let sink = Arc::new(SessionSink::new(sessions, hooks.observer.clone()));
        let gate = Arc::new(NamedGate(Arc::clone(&hooks.gate)));
        let ingest = Ingest::start(config, Arc::clone(&sink) as _, gate).await?;
        let service = Arc::new(Self {
            ingest,
            sink,
            names: Mutex::default(),
            fence: Arc::default(),
            limits,
            reaper: Mutex::new(None),
        });
        service
            .sink
            .drop_listeners()
            .await?
            .add(&(Arc::clone(&service) as Arc<dyn DropListener>));
        let reaper = tokio::spawn(InArea::new(reap(Arc::downgrade(&service)), Area::Ingest));
        *lock(&service.reaper) = Some(reaper);
        let _ = hooks.running.0.set(Arc::clone(&service));
        Ok(service)
    }

    pub(crate) fn limits(&self) -> Limits {
        self.limits
    }

    /// The table that `parts`, a SQL table name, names as of `generation` of the fence; the
    /// name resolves against the server's default catalog and database.
    async fn table(&self, parts: &[String], generation: u64) -> Result<TableId, IngestError> {
        let known = lock(&self.names).get(parts).cloned();
        if let Some((table, at, known_at)) = known
            && known_at == generation
            && at.elapsed() < NAME_MAX_AGE
        {
            return Ok(table);
        }
        match self.sink.resolve(parts).await {
            Ok(table) => {
                lock(&self.names)
                    .insert(parts.to_vec(), (table.clone(), Instant::now(), generation));
                Ok(table)
            }
            Err(error) => {
                lock(&self.names).remove(parts);
                Err(error)
            }
        }
    }

    /// Appends rows to the table that `name` names, and returns the table with the receipt once
    /// the rows are durable in the table's journal.
    pub(crate) async fn append(
        &self,
        name: &str,
        rows: Rows<'_>,
    ) -> Result<(TableId, Receipt), IngestError> {
        let parts: Vec<String> = parse_object_name(name)
            .and_then(from_ast_object_name)
            .map_err(|error| {
                IngestError::InvalidInput(format!("the table name {name:?}: {error}"))
            })?
            .into();
        // Held until the rows are in the journal, so that a drop of the table waits for them,
        // and the table is looked up again if a drop started meanwhile.
        let (table, _appending) = loop {
            let generation = self.fence.generation();
            let table = self.table(&parts, generation).await?;
            if let Some(appending) = self.fence.enter(table_name(&table), generation) {
                break (table, appending);
            }
            self.fence.settled(table_name(&table)).await;
        };
        if let Some(status) = self.ingest.table_status(&table)
            && status.stalled
        {
            return Err(IngestError::Unavailable {
                table,
                message: format!(
                    "publication to the table is stalled: {}",
                    status.last_error.unwrap_or_default()
                ),
            });
        }
        let appended = match rows {
            Rows::Ndjson(data) => self.ingest.append_ndjson(&table, data).await,
            Rows::ArrowStream(data) => self.ingest.append_ipc_stream(&table, data).await,
            Rows::Batches(batches) => self.ingest.append(&table, batches).await,
        };
        match appended {
            Ok(receipt) => Ok((table, receipt)),
            Err(error) => {
                if matches!(error, IngestError::TableNotFound(_)) {
                    lock(&self.names).clear();
                }
                Err(error)
            }
        }
    }

    /// Waits until the table holds the append of `sequence`, for `wait` at most. `false` when it
    /// does not by then: the rows stay journaled and are published later.
    pub(crate) async fn wait_published(
        &self,
        table: &TableId,
        sequence: u64,
        wait: Duration,
    ) -> Result<bool, IngestError> {
        match tokio::time::timeout(wait, self.ingest.wait_published(table, sequence)).await {
            Ok(Ok(())) => Ok(true),
            Ok(Err(error)) => Err(error),
            Err(_) => Ok(false),
        }
    }

    /// Every table that has a journal.
    pub fn status(&self) -> Vec<TableStatus> {
        self.ingest.status()
    }

    /// One table's status by its name, if it has a journal.
    pub fn table_status(&self, table: &TableId) -> Option<TableStatus> {
        self.ingest.table_status(table)
    }

    pub fn metrics(&self) -> MetricsSnapshot {
        self.ingest.metrics()
    }

    /// Stops ingest: appends are refused, and what the journals hold is published for as long
    /// as the configuration allows. The rest is published after the next start.
    pub async fn shutdown(&self) {
        if let Some(reaper) = lock(&self.reaper).take() {
            reaper.abort();
        }
        for status in self.ingest.shutdown().await {
            if status.buffered_rows > 0 {
                log::warn!(
                    "ingest stopped with {} rows of {} in its journal, to be published after the \
                     next start{}",
                    status.buffered_rows,
                    display_name(&status.table),
                    status
                        .last_error
                        .map(|error| format!(": {error}"))
                        .unwrap_or_default()
                );
            }
        }
    }

    /// Stops ingest where it is, as a killed process would.
    #[cfg(test)]
    pub(crate) async fn crash(&self) {
        if let Some(reaper) = lock(&self.reaper).take() {
            reaper.abort();
        }
        self.ingest.crash().await;
    }

    #[cfg(test)]
    pub(crate) fn sink(&self) -> &SessionSink {
        &self.sink
    }

    /// Deletes the journals of the tables that are gone. Looks at the tables whose ingest is
    /// failing, or at every table.
    async fn discard_gone(&self, all: bool) {
        for status in self.ingest.status() {
            let failing = status.last_error.is_some() || status.state != TableState::Active;
            if !(all || failing) {
                continue;
            }
            if !matches!(self.sink.is_gone(&status.table).await, Ok(true)) {
                continue;
            }
            lock(&self.names).retain(|_, (table, _, _)| *table != status.table);
            match self.ingest.discard(&status.table).await {
                Ok(rows) => log::warn!(
                    "the table {} is gone (dropped, or replaced by another of its name): its \
                     ingest journal was deleted with {rows} acknowledged rows that were not \
                     published",
                    display_name(&status.table)
                ),
                Err(error) => log::warn!(
                    "the table {} is gone, and its ingest journal cannot be deleted: {error}",
                    display_name(&status.table)
                ),
            }
        }
    }
}

impl Drop for IngestService {
    fn drop(&mut self) {
        if let Some(reaper) = lock(&self.reaper).take() {
            reaper.abort();
        }
    }
}

/// Looks for tables that are gone for as long as the service lives.
async fn reap(service: Weak<IngestService>) {
    let mut looks = 0;
    loop {
        tokio::time::sleep(REAP_INTERVAL).await;
        let Some(service) = service.upgrade() else {
            return;
        };
        looks += 1;
        service.discard_gone(looks % REAP_ALL_EVERY == 0).await;
    }
}

impl DropListener for IngestService {
    fn dropping<'a>(&'a self, name: &'a DroppedName) -> BoxFuture<'a, Box<dyn Send>> {
        Box::pin(async move { Box::new(self.fence.dropping(name).await) as Box<dyn Send> })
    }
}

/// Asks the server's gate about a table by its name, without the UUID that ingest knows it by.
struct NamedGate(Arc<dyn PublishGate>);

impl PublishGate for NamedGate {
    fn pressure(&self, table: &TableId) -> Pressure {
        match TableId::new(table_name(table).to_vec()) {
            Ok(name) => self.0.pressure(&name),
            Err(_) => Pressure::None,
        }
    }
}

/// The message of `error`, naming its table as SQL does.
pub(crate) fn message(error: &IngestError) -> String {
    let message = error.to_string();
    let table = match error {
        IngestError::Busy { table, .. }
        | IngestError::Schema { table, .. }
        | IngestError::Unavailable { table, .. }
        | IngestError::SequenceConflict { table, .. }
        | IngestError::TableNotFound(table) => table,
        _ => return message,
    };
    message.replace(&table.to_string(), &display_name(table))
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}
