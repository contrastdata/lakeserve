//! The ingest service: the tables' journals under one directory, and the calls of the glue.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use lakeserve_memory::{Area, InArea};
use tokio::time::Instant;

use crate::codec;
use crate::config::IngestConfig;
use crate::error::{IngestError, Result};
use crate::fs::{FileSystem, LocalFs};
use crate::metrics::{Metrics, MetricsSnapshot};
use crate::sink::{IngestSink, PublishGate, TableId};
use crate::table::{CommitBudget, Context, Receipt, Table, TableStatus, blocking};

const LOCK_FILE: &str = "LOCK";

/// Buffered ingest into the tables of one engine.
///
/// An append is written to its table's journal and acknowledged once durable. A publisher per
/// table commits the journaled rows through the [`IngestSink`], and a restart publishes the
/// ones a crash left behind, each exactly once.
pub struct Ingest {
    inner: Arc<Inner>,
}

struct Inner {
    ctx: Arc<Context>,
    tables: Mutex<BTreeMap<TableId, Arc<Table>>>,
    /// Held while this service owns the directory.
    lock: Mutex<Option<Box<dyn Send + Sync>>>,
}

impl Ingest {
    /// Starts ingest over the journals in `config.dir`. Every table that has a journal there
    /// starts recovering at once: its committed sequence is read from `sink`, and the frames
    /// above it are published. Fails when another process holds the directory.
    pub async fn start(
        config: IngestConfig,
        sink: Arc<dyn IngestSink>,
        gate: Arc<dyn PublishGate>,
    ) -> Result<Self> {
        Self::start_on(config, sink, gate, Arc::new(LocalFs)).await
    }

    pub(crate) async fn start_on(
        config: IngestConfig,
        sink: Arc<dyn IngestSink>,
        gate: Arc<dyn PublishGate>,
        fs: Arc<dyn FileSystem>,
    ) -> Result<Self> {
        config.validate()?;
        let dir = config.dir.clone();
        let opened = {
            let (fs, dir) = (Arc::clone(&fs), dir.clone());
            blocking(&Arc::clone(&fs), move || -> std::io::Result<_> {
                fs.create_dir_all(&dir)?;
                let lock = fs.lock(&dir.join(LOCK_FILE))?;
                Ok((lock, fs.read_dir(&dir)?))
            })
            .await
        };
        let (lock, entries) = match opened {
            Some(Ok(opened)) => opened,
            Some(Err(error)) => {
                return Err(IngestError::Config(format!(
                    "cannot open the ingest directory {}: {error}",
                    dir.display()
                )));
            }
            None => return Err(IngestError::Closed),
        };
        let ctx = Arc::new(Context {
            budget: CommitBudget::new(config.max_commits_per_second),
            config,
            sink,
            gate,
            fs,
            metrics: Metrics::default(),
            closing: AtomicBool::new(false),
        });
        let mut tables = BTreeMap::new();
        for entry in entries.iter().filter(|entry| entry.is_dir) {
            match TableId::from_directory_name(&entry.name) {
                Some(id) => {
                    let table = Table::spawn(Arc::clone(&ctx), id.clone(), dir.join(&entry.name));
                    tables.insert(id, table);
                }
                None => log::warn!(
                    "{} is not the journal of a table: left alone",
                    dir.join(&entry.name).display()
                ),
            }
        }
        Ok(Self {
            inner: Arc::new(Inner {
                ctx,
                tables: Mutex::new(tables),
                lock: Mutex::new(Some(lock)),
            }),
        })
    }

    fn tables(&self) -> MutexGuard<'_, BTreeMap<TableId, Arc<Table>>> {
        self.inner
            .tables
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    fn closing(&self) -> bool {
        self.inner.ctx.closing.load(Ordering::Acquire)
    }

    /// The table's ingest, started on its first use. A table gets a journal only once the sink
    /// knows it.
    async fn table(&self, id: &TableId) -> Result<Arc<Table>> {
        if self.closing() {
            return Err(IngestError::Closed);
        }
        if let Some(table) = self.tables().get(id) {
            return Ok(Arc::clone(table));
        }
        let name = id.directory_name()?;
        self.inner.ctx.sink.schema(id).await?;
        let mut tables = self.tables();
        if self.closing() {
            return Err(IngestError::Closed);
        }
        let table = tables.entry(id.clone()).or_insert_with(|| {
            Table::spawn(
                Arc::clone(&self.inner.ctx),
                id.clone(),
                self.inner.ctx.config.dir.join(name),
            )
        });
        Ok(Arc::clone(table))
    }

    /// Appends rows to a table. The batches are fitted to the table's schema by column name;
    /// when they do not fit, the error says why and nothing is journaled. Returns once the rows
    /// are in the journal, durable under the configured [`SyncMode`](crate::SyncMode): from
    /// then on they are published exactly once, whatever fails.
    ///
    /// Concurrent appends to one table share a journal write and a sync. An append past the
    /// table's limits fails with [`IngestError::Busy`] and the delay to retry after. Dropping
    /// the future does not take the rows back once they are queued.
    pub async fn append(&self, table: &TableId, batches: Vec<RecordBatch>) -> Result<Receipt> {
        self.table(table).await?.append(batches).await
    }

    /// Appends the rows of a newline-delimited JSON body, decoded against the table's schema.
    pub async fn append_ndjson(&self, table: &TableId, data: &[u8]) -> Result<Receipt> {
        let table = self.table(table).await?;
        let schema = table.schema().await?;
        let decoded = match codec::decode_ndjson(&schema, data) {
            Ok(batches) => Ok(batches),
            // The body may name a column that the table gained since its schema was read.
            Err(error) => match table.changed_schema(&schema).await {
                Some(fresh) => codec::decode_ndjson(&fresh, data),
                None => Err(error),
            },
        };
        match decoded {
            Ok(batches) => table.append(batches).await,
            Err(error) => {
                Metrics::add(&self.inner.ctx.metrics.appends_rejected, 1);
                Err(error)
            }
        }
    }

    /// Appends the rows of an Arrow IPC stream body.
    pub async fn append_ipc_stream(&self, table: &TableId, data: &[u8]) -> Result<Receipt> {
        let table = self.table(table).await?;
        table.append(codec::decode_ipc_stream(data)?).await
    }

    /// The table's schema as ingest last read it.
    pub async fn schema(&self, table: &TableId) -> Result<SchemaRef> {
        self.table(table).await?.schema().await
    }

    /// Waits until the table holds every append through `sequence`, a sequence of a
    /// [`Receipt`]. Waits as long as publication takes: bound it with a timeout.
    pub async fn wait_published(&self, table: &TableId, sequence: u64) -> Result<()> {
        if sequence == 0 {
            return Ok(());
        }
        let known = self.tables().get(table).cloned();
        match known {
            Some(table) => table.wait_published(sequence).await,
            None => Err(IngestError::InvalidInput(format!(
                "nothing was appended to {table}"
            ))),
        }
    }

    /// Every table that has a journal, in name order.
    pub fn status(&self) -> Vec<TableStatus> {
        let tables: Vec<Arc<Table>> = self.tables().values().cloned().collect();
        let mut status: Vec<TableStatus> = tables.iter().map(|table| table.status()).collect();
        status.sort_by(|a, b| a.table.cmp(&b.table));
        status
    }

    /// One table's status, if it has a journal.
    pub fn table_status(&self, table: &TableId) -> Option<TableStatus> {
        let table = self.tables().get(table).cloned();
        table.map(|table| table.status())
    }

    pub fn metrics(&self) -> MetricsSnapshot {
        self.inner.ctx.metrics.snapshot()
    }

    /// Deletes a table's journal with the rows in it that are not published, and forgets the
    /// table. For a table that was dropped, or whose journal cannot be recovered. Returns how
    /// many acknowledged rows were discarded.
    pub async fn discard(&self, table: &TableId) -> Result<u64> {
        // The table stays known, and refuses appends, until its directory is gone: a new
        // journal must not start in a directory that is being removed.
        let known = self.tables().get(table).cloned();
        let Some(table) = known else {
            return Ok(0);
        };
        table.stop().await;
        let rows = table.status().buffered_rows;
        let (fs, dir) = (Arc::clone(&self.inner.ctx.fs), table.dir().clone());
        let removed = blocking(&self.inner.ctx.fs, move || -> std::io::Result<()> {
            fs.remove_dir_all(&dir)?;
            match dir.parent() {
                Some(parent) => fs.sync_dir(parent),
                None => Ok(()),
            }
        })
        .await;
        match removed {
            Some(Ok(())) => {
                let mut tables = self.tables();
                if tables
                    .get(table.id())
                    .is_some_and(|known| Arc::ptr_eq(known, &table))
                {
                    tables.remove(table.id());
                }
                drop(tables);
                log::warn!(
                    "discarded the journal of {} with {rows} unpublished rows",
                    table.id()
                );
                Ok(rows)
            }
            Some(Err(error)) => Err(IngestError::Unavailable {
                table: table.id().clone(),
                message: format!("cannot remove {}: {error}", table.dir().display()),
            }),
            None => Err(IngestError::Closed),
        }
    }

    /// Stops ingest: refuses new appends, syncs the journals, publishes what the tables buffer
    /// for up to `shutdown_timeout`, and releases the directory. Returns the tables' final
    /// status. Rows that were not published (hard pressure, a failing engine, the timeout) stay
    /// in the journal and are published after the next start.
    pub async fn shutdown(&self) -> Vec<TableStatus> {
        self.inner.ctx.closing.store(true, Ordering::Release);
        let tables: Vec<Arc<Table>> = self.tables().values().cloned().collect();
        let deadline = Instant::now() + self.inner.ctx.config.shutdown_timeout;
        let stopping: Vec<_> = tables
            .iter()
            .map(|table| {
                let table = Arc::clone(table);
                tokio::spawn(InArea::new(
                    async move { table.shutdown(deadline).await },
                    Area::Ingest,
                ))
            })
            .collect();
        for stopped in stopping {
            let _ = stopped.await;
        }
        let status = self.status();
        self.inner.release();
        status
    }

    /// Stops every task where it is, as a killed process would, and waits for them. For tests,
    /// of this crate and of the glue, that start ingest again over the same directory.
    #[doc(hidden)]
    pub async fn crash(&self) {
        self.inner.ctx.closing.store(true, Ordering::Release);
        let tables: Vec<Arc<Table>> = self.tables().values().cloned().collect();
        for task in tables.iter().flat_map(|table| table.abort()) {
            let _ = task.await;
        }
        self.inner.release();
    }

    /// The directory that holds the journals.
    pub fn dir(&self) -> &PathBuf {
        &self.inner.ctx.config.dir
    }
}

impl Inner {
    fn release(&self) {
        self.lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
    }
}

impl Drop for Inner {
    fn drop(&mut self) {
        let tables = self.tables.lock().unwrap_or_else(PoisonError::into_inner);
        for table in tables.values() {
            table.abort();
        }
    }
}
