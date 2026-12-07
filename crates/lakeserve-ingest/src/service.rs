//! The ingest service: per-table journals under one directory and the caller API.

use std::collections::BTreeMap;
use std::fs::File;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use tokio::time::Instant;

use crate::codec;
use crate::config::IngestConfig;
use crate::error::{IngestError, Result};
use crate::journal::{create_dir_all_synced, lock_file, sync_dir};
use crate::metrics::{Metrics, MetricsSnapshot};
use crate::sink::{IngestSink, PublishGate, TableId};
use crate::table::{CommitBudget, Context, Receipt, Table, TableStatus, blocking};

const LOCK_FILE: &str = "LOCK";
/// Bodies at or above this size are decoded on a blocking thread so async workers stay responsive.
const OFFLOAD_BYTES: usize = 64 * 1024;

/// Buffered ingest into the tables of one engine.
pub struct Ingest {
    inner: Arc<Inner>,
}

struct Inner {
    ctx: Arc<Context>,
    tables: Mutex<BTreeMap<TableId, Arc<Table>>>,
    lock: Mutex<Option<File>>,
}

impl Ingest {
    /// Starts ingest over the journals in `config.dir`. Existing table journals recover and
    /// resume publishing immediately. Fails if another process holds the directory lock.
    pub async fn start(
        config: IngestConfig,
        sink: Arc<dyn IngestSink>,
        gate: Arc<dyn PublishGate>,
    ) -> Result<Self> {
        config.validate()?;
        let dir = config.dir.clone();
        let opened = {
            let dir = dir.clone();
            blocking(move || -> std::io::Result<_> {
                create_dir_all_synced(&dir)?;
                let lock = lock_file(&dir.join(LOCK_FILE))?;
                let mut dirs = Vec::new();
                for entry in std::fs::read_dir(&dir)? {
                    let entry = entry?;
                    if entry.metadata()?.is_dir()
                        && let Ok(name) = entry.file_name().into_string()
                    {
                        dirs.push(name);
                    }
                }
                Ok((lock, dirs))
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
            metrics: Metrics::default(),
            closing: AtomicBool::new(false),
        });
        let mut tables = BTreeMap::new();
        for name in entries {
            match TableId::from_directory_name(&name) {
                Some(id) => {
                    let table = Table::spawn(Arc::clone(&ctx), id.clone(), dir.join(&name));
                    tables.insert(id, table);
                }
                None => log::warn!(
                    "{} is not the journal of a table: left alone",
                    dir.join(&name).display()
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

    /// Appends batches to a table, returning once synced to the table's journal.
    pub async fn append(&self, table: &TableId, batches: Vec<RecordBatch>) -> Result<Receipt> {
        self.table(table).await?.append(batches).await
    }

    /// Appends rows from an NDJSON body decoded against the table's schema.
    pub async fn append_ndjson(&self, table: &TableId, data: &[u8]) -> Result<Receipt> {
        let table = self.table(table).await?;
        let schema = table.schema().await?;
        let decoded = match decode_ndjson_maybe_offload(&schema, data).await {
            Ok(batches) => Ok(batches),
            Err(error) => match table.changed_schema(&schema).await {
                Some(fresh) => decode_ndjson_maybe_offload(&fresh, data).await,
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

    /// Appends rows from an Arrow IPC stream body.
    pub async fn append_ipc_stream(&self, table: &TableId, data: &[u8]) -> Result<Receipt> {
        let table = self.table(table).await?;
        let batches = if data.len() >= OFFLOAD_BYTES {
            let owned = data.to_vec();
            blocking(move || codec::decode_ipc_stream(&owned))
                .await
                .ok_or(IngestError::Closed)??
        } else {
            codec::decode_ipc_stream(data)?
        };
        table.append(batches).await
    }

    /// The table's schema as ingest last read it.
    pub async fn schema(&self, table: &TableId) -> Result<SchemaRef> {
        self.table(table).await?.schema().await
    }

    /// Waits until the table holds every append through `sequence`.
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

    /// Deletes a table's journal and forgets the table. Returns how many unpublished rows were
    /// discarded.
    pub async fn discard(&self, table: &TableId) -> Result<u64> {
        let known = self.tables().get(table).cloned();
        let Some(table) = known else {
            return Ok(0);
        };
        table.stop().await;
        let rows = table.status().buffered_rows;
        let dir = table.dir().clone();
        let removed = blocking(move || -> std::io::Result<()> {
            match std::fs::remove_dir_all(&dir) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(e),
            }
            match dir.parent() {
                Some(parent) => sync_dir(parent),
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

    /// Stops ingest, publishes buffered rows up to `shutdown_timeout`, and releases the lock.
    pub async fn shutdown(&self) -> Vec<TableStatus> {
        self.inner.ctx.closing.store(true, Ordering::Release);
        let tables: Vec<Arc<Table>> = self.tables().values().cloned().collect();
        let deadline = Instant::now() + self.inner.ctx.config.shutdown_timeout;
        let stopping: Vec<_> = tables
            .iter()
            .map(|table| {
                let table = Arc::clone(table);
                tokio::spawn(async move { table.shutdown(deadline).await })
            })
            .collect();
        for stopped in stopping {
            let _ = stopped.await;
        }
        let status = self.status();
        self.inner.release();
        status
    }

    /// Aborts all table tasks immediately to simulate a process crash in tests.
    #[doc(hidden)]
    pub async fn crash(&self) {
        self.inner.ctx.closing.store(true, Ordering::Release);
        let tables: Vec<Arc<Table>> = self.tables().values().cloned().collect();
        for task in tables.iter().flat_map(|table| table.abort()) {
            let _ = task.await;
        }
        self.inner.release();
    }

    pub fn dir(&self) -> &PathBuf {
        &self.inner.ctx.config.dir
    }
}

async fn decode_ndjson_maybe_offload(schema: &SchemaRef, data: &[u8]) -> Result<Vec<RecordBatch>> {
    if data.len() >= OFFLOAD_BYTES {
        let schema = Arc::clone(schema);
        let owned = data.to_vec();
        blocking(move || codec::decode_ndjson(&schema, &owned))
            .await
            .ok_or(IngestError::Closed)?
    } else {
        codec::decode_ndjson(schema, data)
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
