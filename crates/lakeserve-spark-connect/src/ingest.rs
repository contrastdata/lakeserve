//! Buffered ingest in the server: `POST /v1/ingest` appends rows to a table's journal
//! ([`lakeserve_ingest`]) and answers once durable, while a background publisher commits appends
//! directly to Iceberg tables.

mod fence;
pub(crate) mod http;
pub(crate) mod sink;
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
use lakeserve_common::config::IngestConfig as IngestSettings;
use lakeserve_ingest::{Ingest, IngestConfig};
pub use lakeserve_ingest::{
    IngestError, MetricsSnapshot, OpenGate, Pressure, PublishGate, Receipt, TableId, TableState,
    TableStatus,
};
use lakeserve_session::session_manager::SessionManager;
use lakeserve_sql_analyzer::expression::from_ast_object_name;
use lakeserve_sql_analyzer::parser::parse_object_name;
use tokio::task::JoinHandle;
use tokio::time::Instant;

use self::fence::DropFence;
pub use self::sink::SEQUENCE_PROPERTY;
use self::sink::{SessionSink, display_name, table_name};

const NAME_MAX_AGE: Duration = Duration::from_secs(1);
const REAP_INTERVAL: Duration = Duration::from_secs(2);
const REAP_ALL_EVERY: u64 = 30;

/// What ingest takes from the rest of the server.
#[derive(Clone)]
pub struct IngestHooks {
    /// Holds publication to a table back while its maintenance is behind.
    pub gate: Arc<dyn PublishGate>,
    /// Populated once the service starts, for metrics.
    pub running: Arc<RunningIngest>,
}

impl Default for IngestHooks {
    fn default() -> Self {
        Self {
            gate: Arc::new(OpenGate),
            running: Arc::default(),
        }
    }
}

/// The ingest service of a server, once started.
#[derive(Default)]
pub struct RunningIngest(OnceLock<Arc<IngestService>>);

impl RunningIngest {
    pub fn get(&self) -> Option<&Arc<IngestService>> {
        self.0.get()
    }
}

/// HTTP endpoint limits outside the journal crate.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Limits {
    pub max_request_bytes: usize,
    pub max_wait: Duration,
}

/// A request body.
pub(crate) enum Rows<'a> {
    Ndjson(&'a [u8]),
    ArrowStream(&'a [u8]),
    #[cfg_attr(not(test), expect(dead_code))]
    Batches(Vec<RecordBatch>),
}

fn journal_config(settings: &IngestSettings, directory: &str) -> IngestConfig {
    let mut config = IngestConfig::new(PathBuf::from(directory));
    config.publish_age = Duration::from_millis(settings.publish_interval_ms);
    config.throttled_publish_age = config.throttled_publish_age.max(config.publish_age);
    config.min_commit_interval = config.min_commit_interval.min(config.publish_age);
    config.max_journal_bytes = settings.max_journal_bytes;
    config.max_buffered_bytes = settings.max_buffered_bytes;
    config.max_append_bytes = config
        .max_append_bytes
        .min(settings.max_journal_bytes / 2)
        .min(settings.max_buffered_bytes)
        .max(1);
    config.shutdown_timeout = Duration::from_secs(settings.shutdown_timeout_secs);
    config
}

/// Buffered ingest into Iceberg tables of a server's catalogs.
pub struct IngestService {
    ingest: Ingest,
    sink: Arc<SessionSink>,
    names: Mutex<HashMap<Vec<String>, (TableId, Instant, u64)>>,
    fence: Arc<DropFence>,
    limits: Limits,
    reaper: Mutex<Option<JoinHandle<()>>>,
}

impl IngestService {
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
        let sink = Arc::new(SessionSink::new(sessions));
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
        let reaper = tokio::spawn(reap(Arc::downgrade(&service)));
        *lock(&service.reaper) = Some(reaper);
        let _ = hooks.running.0.set(Arc::clone(&service));
        Ok(service)
    }

    pub(crate) fn limits(&self) -> Limits {
        self.limits
    }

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
        let (table, _appending) = loop {
            let generation = self.fence.generation();
            let table = self.table(&parts, generation).await?;
            if let Some(appending) = self.fence.enter(table_name(&table), generation) {
                break (table, appending);
            }
            self.fence.settled(table_name(&table)).await;
        };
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

    pub fn status(&self) -> Vec<TableStatus> {
        self.ingest.status()
    }

    pub fn table_status(&self, table: &TableId) -> Option<TableStatus> {
        self.ingest.table_status(table)
    }

    pub fn metrics(&self) -> MetricsSnapshot {
        self.ingest.metrics()
    }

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

async fn reap(service: Weak<IngestService>) {
    let mut looks = 0u64;
    loop {
        let Some(upgraded) = service.upgrade() else {
            return;
        };
        let fence = Arc::clone(&upgraded.fence);
        drop(upgraded);
        let dropped = tokio::select! {
            () = fence.wait_drop_finished() => true,
            () = tokio::time::sleep(REAP_INTERVAL) => false,
        };
        let Some(service) = service.upgrade() else {
            return;
        };
        looks += 1;
        service
            .discard_gone(dropped || looks.is_multiple_of(REAP_ALL_EVERY))
            .await;
    }
}

impl DropListener for IngestService {
    fn dropping<'a>(&'a self, name: &'a DroppedName) -> BoxFuture<'a, Box<dyn Send>> {
        Box::pin(async move { Box::new(self.fence.dropping(name).await) as Box<dyn Send> })
    }
}

struct NamedGate(Arc<dyn PublishGate>);

impl PublishGate for NamedGate {
    fn pressure(&self, table: &TableId) -> Pressure {
        match TableId::new(table_name(table).to_vec()) {
            Ok(name) => self.0.pressure(&name),
            Err(_) => Pressure::None,
        }
    }
}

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
