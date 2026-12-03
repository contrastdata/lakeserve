use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use futures::TryStreamExt;
use lakeserve_common_datafusion::extension::SessionExtension;
use lakeserve_execution::reuse::{ArtifactCache, ArtifactCacheStats};
use lakeserve_system_store::catalog::{EntryRow, SummaryRow, SystemTable};
use lakeserve_system_store::{SystemStoreReader, SystemStoreResult};
use tokio::sync::mpsc;

use crate::batch::{SystemTableRow, build_rows};
use crate::predicate::PredicateExtractor;

pub struct SystemTableService {
    store_reader: SystemStoreReader,
    batch_size: usize,
    /// The artifacts that this process keeps for later queries, if it keeps any.
    artifacts: Option<Arc<ArtifactCache>>,
}

impl SystemTableService {
    pub fn new(store_reader: SystemStoreReader, batch_size: usize) -> Self {
        Self {
            store_reader,
            batch_size,
            artifacts: None,
        }
    }

    /// The service of a process that keeps `artifacts`, which the tables of the `reuse`
    /// database list.
    pub fn with_artifacts(mut self, artifacts: Option<Arc<ArtifactCache>>) -> Self {
        self.artifacts = artifacts;
        self
    }

    pub async fn read(
        &self,
        table: SystemTable,
        projection: Option<Vec<usize>>,
        filters: Vec<Arc<dyn PhysicalExpr>>,
        fetch: Option<usize>,
    ) -> Result<SendableRecordBatchStream> {
        let fetch = fetch.unwrap_or(usize::MAX);
        let mut filters = PredicateExtractor::new(filters);
        let stream = match table {
            SystemTable::Options => {
                let key = filters.extract_or_default("key")?;
                filters.finalize()?;
                build_rows_stream(
                    SystemTable::Options,
                    self.store_reader
                        .read_options(key, fetch, self.batch_size)?,
                    projection,
                )?
            }
            SystemTable::Sessions => {
                let session_id = filters.extract_or_default("session_id")?;
                filters.finalize()?;
                build_rows_stream(
                    SystemTable::Sessions,
                    self.store_reader
                        .read_sessions(session_id, fetch, self.batch_size)?,
                    projection,
                )?
            }
            SystemTable::Entries => {
                filters.finalize()?;
                let entries = self
                    .artifacts
                    .iter()
                    .flat_map(|artifacts| artifacts.entries());
                let rows = entries.take(fetch).map(|entry| EntryRow {
                    kind: entry.kind.to_string(),
                    fingerprint: entry.key.to_string(),
                    bytes: count(entry.bytes),
                    cost_seconds: entry.cost.as_secs_f64(),
                    hits: count(entry.hits),
                    last_used: DateTime::<Utc>::from(entry.last_used),
                    benefit: entry.benefit,
                });
                self.listed_rows_stream(table, rows.collect(), projection)?
            }
            SystemTable::Summary => {
                filters.finalize()?;
                let stats = self.artifacts.as_ref().map(|artifacts| artifacts.stats());
                let ArtifactCacheStats {
                    entries,
                    held_bytes,
                    capacity_bytes,
                    limit_bytes,
                    hits,
                    misses,
                    stored,
                    evicted,
                    declined_size,
                    declined_room,
                    saved_nanos,
                    stored_nanos,
                } = stats.unwrap_or_default();
                let row = SummaryRow {
                    limit_bytes: count(limit_bytes),
                    capacity_bytes: count(capacity_bytes),
                    held_bytes: count(held_bytes),
                    entries: count(entries),
                    hits: count(hits),
                    misses: count(misses),
                    stored: count(stored),
                    evicted: count(evicted),
                    declined_size: count(declined_size),
                    declined_room: count(declined_room),
                    saved_seconds: Duration::from_nanos(saved_nanos).as_secs_f64(),
                    stored_seconds: Duration::from_nanos(stored_nanos).as_secs_f64(),
                };
                let rows = std::iter::once(row).take(fetch).collect();
                self.listed_rows_stream(table, rows, projection)?
            }
        };
        Ok(stream)
    }

    /// The stream of `rows` of `table`, which are listed rather than read from the store,
    /// in batches of the size of the service.
    fn listed_rows_stream<T>(
        &self,
        table: SystemTable,
        rows: Vec<T>,
        projection: Option<Vec<usize>>,
    ) -> Result<SendableRecordBatchStream>
    where
        T: SystemTableRow + Send + 'static,
    {
        let schema = projected_schema(table, projection.as_deref())?;
        let mut rows = rows.into_iter().peekable();
        let mut batches = vec![];
        while rows.peek().is_some() {
            batches.push(
                rows.by_ref()
                    .take(self.batch_size.max(1))
                    .collect::<Vec<_>>(),
            );
        }
        let batches = batches.into_iter().map(move |rows| {
            build_rows(table, rows).and_then(|batch| project_batch(batch, projection.as_deref()))
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            schema,
            futures::stream::iter(batches),
        )))
    }
}

/// A count as a column of type `BIGINT` holds it.
fn count(value: impl TryInto<i64>) -> i64 {
    value.try_into().unwrap_or(i64::MAX)
}

fn projected_schema(table: SystemTable, projection: Option<&[usize]>) -> Result<SchemaRef> {
    match projection {
        Some(projection) => Ok(Arc::new(table.schema().project(projection)?)),
        None => Ok(table.schema()),
    }
}

fn project_batch(batch: RecordBatch, projection: Option<&[usize]>) -> Result<RecordBatch> {
    match projection {
        Some(projection) => Ok(batch.project(projection)?),
        None => Ok(batch),
    }
}

fn build_rows_stream<T>(
    table: SystemTable,
    rows: mpsc::Receiver<SystemStoreResult<Option<Vec<T>>>>,
    projection: Option<Vec<usize>>,
) -> Result<SendableRecordBatchStream>
where
    T: SystemTableRow + Send + 'static,
{
    let schema = projected_schema(table, projection.as_deref())?;
    let stream = futures::stream::try_unfold(rows, |mut rows| async move {
        match rows.recv().await {
            Some(Ok(Some(batch))) => Ok(Some((batch, rows))),
            Some(Ok(None)) => Ok(None),
            Some(Err(error)) => Err(DataFusionError::External(Box::new(error))),
            None => Err(DataFusionError::Internal(
                "system store read ended before reporting completion".to_string(),
            )),
        }
    });
    let stream = stream.and_then(move |rows| {
        futures::future::ready(
            build_rows(table, rows).and_then(|batch| project_batch(batch, projection.as_deref())),
        )
    });
    Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
}

impl SessionExtension for SystemTableService {
    fn name() -> &'static str {
        "SystemTableService"
    }
}
