//! Async insert in the server: the [`Buffer`] of `lakeserve-ingest`, which sessions reach as a
//! session extension, and the commit it calls, an ordinary insert plan run through the job runner
//! of a session the server owns.
//!
//! A statement whose plan is an append that may be buffered (see
//! [`lakeserve_iceberg::buffered_append`]) runs its rows, cast and fitted to the table, in its own
//! session: anything that one statement's rows can fail on fails there, for that statement only.
//! It then gives back its place among the admitted requests and hands the rows to the buffer,
//! which commits them with the other statements' rows for the table and answers each once the
//! commit has ended. Spark Connect, PostgreSQL and HTTP statements all come here, through
//! [`buffered`], and `POST /v1/ingest` through [`buffered_rows`].

use std::sync::{Arc, Mutex, OnceLock, PoisonError, Weak};
use std::time::Duration;

use async_trait::async_trait;
use datafusion::arrow::array::{Array, AsArray, RecordBatch};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Int64Type, Schema, SchemaRef};
use datafusion::common::{DataFusionError, Result, internal_err};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};
use datafusion::logical_expr::LogicalPlan;
use datafusion::physical_plan::common::collect;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::prelude::SessionContext;
use lakeserve_catalog::manager::CatalogManager;
use lakeserve_common::config::InsertConfig;
use lakeserve_common_datafusion::command::CommandOutput;
use lakeserve_common_datafusion::error::UnavailableError;
use lakeserve_common_datafusion::extension::{SessionExtension, SessionExtensionAccessor};
use lakeserve_common_datafusion::session::job::JobService;
use lakeserve_execution::options::LakeserveOptions;
use lakeserve_iceberg::buffered_append::{bufferable_append, buffered_append};
use lakeserve_iceberg::file_counts::FileCounts;
pub use lakeserve_ingest::BufferStats;
use lakeserve_ingest::{
    Append, Buffer, BufferOptions, Committed, InsertError, InsertPressure, Pressure, Reserve,
    TableKey, Work,
};
use lakeserve_maintenance::{Policy, insert_pressure};
use lakeserve_memory::Tracked;
use lakeserve_plan::resolver::PlanResolver;
use lakeserve_plan::{NamedPlan, plan_replannable};
use lakeserve_session::session_manager::SessionManager;
use uuid::Uuid;

use crate::entrypoint::AdmissionControl;
use crate::query_events::Execution;
use crate::session::SparkSession;

/// The user that the server's own session for commits runs as.
const USER_ID: &str = "lakeserve-insert";

/// Work below this many bytes runs where it is, as it costs less than handing it over.
pub(crate) const SMALL_WORK: usize = 64 << 10;

/// How a server of `config` buffers its inserts.
pub fn buffer_options(config: &InsertConfig) -> BufferOptions {
    let size = |bytes: u64| usize::try_from(bytes).unwrap_or(usize::MAX);
    BufferOptions {
        interval: Duration::from_millis(config.interval_ms),
        commit_size: size(config.commit_size),
        max_size: size(config.buffer_size),
        ..BufferOptions::default()
    }
}

/// What the buffer works through once the server has started.
struct Started {
    sessions: SessionManager,
    file_counts: Arc<FileCounts>,
}

/// The server's buffer of inserted rows, which every session reaches as a session extension.
pub struct AsyncInserts {
    buffer: Buffer<SessionAppend>,
    /// The commits' session, once the server's sessions exist.
    sessions: Arc<OnceLock<Started>>,
}

impl SessionExtension for AsyncInserts {
    fn name() -> &'static str {
        "async inserts"
    }
}

impl AsyncInserts {
    /// A buffer whose rows are held in `memory_pool`, the server's, and whose commits each take
    /// a place from `admission`, as a request does.
    pub fn new(
        options: BufferOptions,
        memory_pool: &Arc<dyn MemoryPool>,
        admission: AdmissionControl,
    ) -> Arc<Self> {
        let sessions = Arc::new(OnceLock::new());
        let append = SessionAppend {
            sessions: Arc::clone(&sessions),
            session_id: Mutex::new(Uuid::new_v4().to_string()),
            admission,
        };
        let pressure: Box<dyn Pressure> = Box::new(FilePressure {
            sessions: Arc::clone(&sessions),
            known: Mutex::default(),
        });
        let memory = Box::new(PoolReserve(
            MemoryConsumer::new("buffered inserts").register(memory_pool),
        ));
        Arc::new(Self {
            buffer: Buffer::new(append, pressure, memory, options),
            sessions,
        })
    }

    /// Lets the buffer commit through `sessions`, the server's, and push back on inserts into
    /// tables that Lakeserve maintains as their backlog of small files in `file_counts` grows.
    pub fn start(&self, sessions: SessionManager, file_counts: Arc<FileCounts>) {
        let _ = self.sessions.set(Started {
            sessions,
            file_counts,
        });
    }

    /// Stops taking rows, commits what is buffered and returns once every statement is answered.
    pub async fn close(&self) {
        self.buffer.close().await;
    }

    pub fn stats(&self) -> BufferStats {
        self.buffer.stats()
    }

    /// The most bytes of rows the buffer holds over all tables.
    pub fn max_size(&self) -> usize {
        self.buffer.options().max_size
    }

    /// The identity under which the work of inserts into `table` is ranked.
    pub(crate) fn work(&self, table: &TableKey) -> Option<Arc<Work>> {
        self.buffer.work(table)
    }
}

/// Runs `plan` as a buffered append if the session buffers its inserts and the plan is one it
/// may buffer: `None` if not, for the plan to run as any other. The returned stream holds the
/// statement's answer, which comes once its rows are committed.
pub(crate) async fn buffered(
    ctx: &SessionContext,
    plan: &LogicalPlan,
    execution: Weak<Execution>,
) -> Result<Option<SendableRecordBatchStream>> {
    let enabled = LakeserveOptions::of(ctx.state_ref().read().config().options())?.async_insert;
    if !enabled {
        return Ok(None);
    }
    let Some(prepared) = prepare(ctx, plan).await? else {
        return Ok(None);
    };
    let output = prepared.output;
    let schema = output.schema();
    let ctx = ctx.clone();
    let answer = async move {
        let (rows, _) = prepared.run(&ctx, execution).await?;
        let rows = i64::try_from(rows).unwrap_or(i64::MAX);
        match output {
            CommandOutput::Empty => output.batch(&[]),
            _ => output.batch(&[rows]),
        }
    };
    Ok(Some(Box::pin(RecordBatchStreamAdapter::new(
        schema,
        futures::stream::once(answer),
    ))))
}

/// Runs `plan` as a buffered append, as [`buffered`] does whatever the session's setting, and
/// answers the rows it committed and the snapshot it committed them in; `None` if it is not an
/// append that may be buffered.
pub(crate) async fn buffered_rows(
    ctx: &SessionContext,
    plan: &LogicalPlan,
    execution: Weak<Execution>,
) -> Result<Option<(u64, Option<Committed>)>> {
    match prepare(ctx, plan).await? {
        Some(prepared) => Ok(Some(prepared.run(ctx, execution).await?)),
        None => Ok(None),
    }
}

/// The identity under which the work of `plan`, an append that may be buffered, is ranked.
pub(crate) async fn table_work(
    ctx: &SessionContext,
    plan: &LogicalPlan,
) -> Result<Option<Arc<Work>>> {
    Ok(prepare(ctx, plan).await?.map(|prepared| prepared.work))
}

/// An append that the buffer of the session takes, with what it needs to run.
struct Prepared {
    inserts: Arc<AsyncInserts>,
    key: TableKey,
    work: Arc<Work>,
    input: LogicalPlan,
    output: CommandOutput,
}

async fn prepare(ctx: &SessionContext, plan: &LogicalPlan) -> Result<Option<Prepared>> {
    let Ok(inserts) = ctx.extension::<AsyncInserts>() else {
        return Ok(None);
    };
    let Some(append) = bufferable_append(plan) else {
        return Ok(None);
    };
    let (uuid, schema_id) = append.version;
    let name = ctx
        .extension::<CatalogManager>()?
        .resolve_fully_qualified_object_name(&append.table)
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let key = TableKey {
        uuid,
        schema_id,
        name,
    };
    let Some(work) = inserts.work(&key) else {
        return Err(insert_error(InsertError::Closed));
    };
    Ok(Some(Prepared {
        inserts,
        key,
        work,
        input: append.input.as_ref().clone(),
        output: append.output,
    }))
}

impl Prepared {
    /// Runs the statement's rows in its session, as work of the table, and hands them to the
    /// buffer once they fit the table, giving back the execution's place meanwhile. Rows that
    /// take more memory than the whole buffer may hold commit on their own, in the session.
    async fn run(
        self,
        ctx: &SessionContext,
        execution: Weak<Execution>,
    ) -> Result<(u64, Option<Committed>)> {
        let Self {
            inserts,
            key,
            work,
            input,
            output: _,
        } = self;
        let batches = run_plan(&with_work(ctx, &work), input).await?;
        let batches: Vec<_> = batches.into_iter().filter(|b| b.num_rows() > 0).collect();
        let rows: u64 = batches.iter().map(|b| b.num_rows() as u64).sum();
        if rows == 0 {
            return Ok((0, None));
        }
        let bytes: usize = batches.iter().map(RecordBatch::get_array_memory_size).sum();
        if bytes > inserts.max_size() {
            inserts
                .buffer
                .check_direct_insert(&key)
                .await
                .map_err(insert_error)?;
            let snapshot_id = commit_rows(&with_work(ctx, &work), &key, batches).await?;
            return Ok((rows, Some(Committed { snapshot_id })));
        }
        if let Some(execution) = execution.upgrade() {
            execution.release_admission();
        }
        let committed = inserts.buffer.insert(&key, batches, rows).await;
        if let Ok(catalogs) = ctx.extension::<CatalogManager>() {
            let _ = catalogs.table_written(&key.name);
        }
        match committed {
            Ok(committed) => Ok((rows, Some(committed))),
            Err(e) => Err(insert_error(e)),
        }
    }
}

/// The error a statement fails with when its rows were not committed.
fn insert_error(error: InsertError<DataFusionError>) -> DataFusionError {
    match error {
        InsertError::Commit(e) => DataFusionError::Shared(e),
        InsertError::Busy { retry_after, .. } => DataFusionError::External(Box::new(
            UnavailableError::with_retry_after(error.to_string(), retry_after),
        )),
        InsertError::Closed => {
            DataFusionError::External(Box::new(UnavailableError::new(error.to_string())))
        }
    }
}

/// The session of `ctx`, with its queries run as queries of `work`.
fn with_work(ctx: &SessionContext, work: &Arc<Work>) -> SessionContext {
    let mut state = ctx.state();
    state.config_mut().set_extension(Arc::clone(work));
    SessionContext::new_with_state(state)
}

/// Plans `plan` and runs it to its end through the session's job runner.
async fn run_plan(ctx: &SessionContext, plan: LogicalPlan) -> Result<Vec<RecordBatch>> {
    let (physical, ..) = plan_replannable(ctx, NamedPlan { plan, fields: None })
        .await
        .map_err(plan_error)?;
    let stream = ctx
        .extension::<JobService>()?
        .runner()
        .execute(ctx, physical)
        .await?;
    collect(stream).await
}

fn plan_error(error: lakeserve_plan::error::PlanError) -> DataFusionError {
    match error {
        lakeserve_plan::error::PlanError::DataFusionError(e) => e,
        e => DataFusionError::Plan(e.to_string()),
    }
}

/// Runs `f`, CPU-heavy work of `size` bytes for `work`, as work that the CPU slots limit, unless
/// it is small: on the runtime's threads, never on its blocking pool.
pub(crate) async fn run_as_work<R: Send + 'static>(
    work: &Arc<Work>,
    size: usize,
    f: impl FnOnce() -> R + Send + 'static,
) -> Result<R> {
    if size < SMALL_WORK {
        return Ok(f());
    }
    let query = work.query();
    tokio::spawn(Tracked::gated(async move { f() }, query))
        .await
        .map_err(|e| DataFusionError::ExecutionJoin(Box::new(e)))
}

/// Commits buffered rows with an ordinary insert plan, in a session the server owns, through its
/// job runner.
struct SessionAppend {
    sessions: Arc<OnceLock<Started>>,
    session_id: Mutex<String>,
    admission: AdmissionControl,
}

impl SessionAppend {
    /// The server's session for commits, created again if it was closed.
    async fn session(&self) -> Result<SessionContext> {
        let Some(Started { sessions, .. }) = self.sessions.get() else {
            return internal_err!("the server's sessions have not started");
        };
        let current = || {
            self.session_id
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone()
        };
        let id = current();
        if let Ok(ctx) = sessions
            .get_or_create_session_context(id.clone(), USER_ID.to_string())
            .await
        {
            return Ok(ctx);
        }
        {
            let mut held = self
                .session_id
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if *held == id {
                *held = Uuid::new_v4().to_string();
            }
        }
        sessions
            .get_or_create_session_context(current(), USER_ID.to_string())
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))
    }
}

#[async_trait]
impl Append for SessionAppend {
    type Error = DataFusionError;

    async fn append(
        &self,
        table: &TableKey,
        work: &Arc<Work>,
        batches: Vec<RecordBatch>,
    ) -> Result<i64> {
        let _admitted = (self.admission)(None).await?;
        let ctx = with_work(&self.session().await?, work);
        commit_rows(&ctx, table, batches).await
    }
}

/// Commits `batches` to `table` in the session of `ctx` with an ordinary insert plan, provided
/// that the table still has the UUID of `table`, and answers the snapshot that holds them.
async fn commit_rows(
    ctx: &SessionContext,
    table: &TableKey,
    batches: Vec<RecordBatch>,
) -> Result<i64> {
    let (schema, batches) = one_schema(batches)?;
    let config = ctx
        .extension::<SparkSession>()?
        .plan_config()
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let plan = PlanResolver::new(ctx, config)
        .resolve_append(&table.name, schema, batches)
        .await
        .map_err(plan_error)?;
    let Some(append) = bufferable_append(&plan) else {
        return Err(DataFusionError::Plan(format!(
            "{} is no longer an Iceberg table that buffered inserts append to",
            table.name.join(".")
        )));
    };
    if append.version.0 == table.uuid && append.version.1 != table.schema_id {
        return Err(DataFusionError::Plan(
            "table schema changed before the buffered insert committed".to_string(),
        ));
    }
    let plan = buffered_append(plan, table.uuid)?;
    let answer = run_plan(ctx, plan).await?;
    let snapshot = answer
        .iter()
        .find(|batch| batch.num_rows() > 0 && batch.num_columns() == 2)
        .map(|batch| batch.column(1).as_primitive::<Int64Type>())
        .filter(|ids| ids.is_valid(0))
        .map(|ids| ids.value(0));
    match snapshot {
        Some(id) => Ok(id),
        None => internal_err!("the commit of buffered rows added no snapshot"),
    }
}

/// `batches`, the rows of statements that each fitted them to the table, with one schema: that
/// of the first, allowing different nullability and Arrow encodings of strings and bytes.
fn one_schema(batches: Vec<RecordBatch>) -> Result<(SchemaRef, Vec<RecordBatch>)> {
    let Some(first) = batches.first().map(RecordBatch::schema) else {
        return internal_err!("a commit of buffered rows has no rows");
    };
    if batches.iter().all(|batch| batch.schema() == first) {
        return Ok((first, batches));
    }
    let fields = first
        .fields()
        .iter()
        .enumerate()
        .map(|(i, field)| {
            let nullable = batches.iter().any(|batch| {
                batch
                    .schema()
                    .fields()
                    .get(i)
                    .is_none_or(|f| f.is_nullable())
            });
            field.as_ref().clone().with_nullable(nullable)
        })
        .collect::<Vec<_>>();
    let schema = Arc::new(Schema::new_with_metadata(fields, first.metadata().clone()));
    let batches = batches
        .into_iter()
        .map(|batch| {
            if batch.num_columns() != schema.fields().len() {
                return internal_err!("buffered rows of one table have different columns");
            }
            let binary = |ty: &DataType| {
                matches!(
                    ty,
                    DataType::Binary | DataType::LargeBinary | DataType::BinaryView
                )
            };
            for (source, target) in batch.schema().fields().iter().zip(schema.fields()) {
                let (from, to) = (source.data_type(), target.data_type());
                if source.name() != target.name()
                    || !(from == to
                        || from.is_string() && to.is_string()
                        || binary(from) && binary(to))
                {
                    return Err(DataFusionError::Plan(
                        "table schema changed between buffered inserts".to_string(),
                    ));
                }
            }
            let columns = batch
                .columns()
                .iter()
                .zip(schema.fields())
                .map(|(column, field)| cast(column, field.data_type()))
                .collect::<Result<Vec<_>, _>>()?;
            Ok(RecordBatch::try_new(Arc::clone(&schema), columns)?)
        })
        .collect::<Result<Vec<_>>>()?;
    Ok((schema, batches))
}

/// The server's memory, as a reservation in its pool.
struct PoolReserve(MemoryReservation);

impl Reserve for PoolReserve {
    fn try_grow(&self, bytes: usize) -> bool {
        self.0.try_grow(bytes).is_ok()
    }

    fn shrink(&self, bytes: usize) {
        self.0.shrink(bytes);
    }
}

/// Insert pressure from the file counts of each table, read again before each commit to it.
struct FilePressure {
    sessions: Arc<OnceLock<Started>>,
    /// The pressure of each table as last read.
    known: Mutex<std::collections::HashMap<Uuid, InsertPressure>>,
}

#[async_trait]
impl Pressure for FilePressure {
    fn current(&self, table: &TableKey) -> InsertPressure {
        self.known
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&table.uuid)
            .copied()
            .unwrap_or(InsertPressure::None)
    }

    async fn refresh(&self, table: &TableKey) -> InsertPressure {
        let pressure = self.read(table).await.unwrap_or_else(|e| {
            log::debug!("the file counts of {table} could not be read: {e}");
            InsertPressure::None
        });
        let mut known = self.known.lock().unwrap_or_else(PoisonError::into_inner);
        match pressure {
            InsertPressure::None => known.remove(&table.uuid),
            pressure => known.insert(table.uuid, pressure),
        };
        pressure
    }
}

impl FilePressure {
    async fn read(&self, table: &TableKey) -> Result<InsertPressure> {
        let Some(Started {
            sessions,
            file_counts,
        }) = self.sessions.get()
        else {
            return Ok(InsertPressure::None);
        };
        let ctx = sessions
            .get_or_create_session_context(PRESSURE_SESSION.to_string(), USER_ID.to_string())
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let Some(counts) = file_counts.refresh(&ctx, &table.name).await? else {
            return Ok(InsertPressure::None);
        };
        if !counts.maintained {
            return Ok(InsertPressure::None);
        }
        Ok(insert_pressure(
            &counts,
            &Policy::for_table(&counts.properties),
        ))
    }
}

/// The server's session for reading file counts.
const PRESSURE_SESSION: &str = "00000000-0000-4000-8000-00000000f11e";

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{ArrayRef, Int32Array, Int64Array};

    use super::*;

    #[test]
    fn schema_changes_cannot_relabel_or_narrow_buffered_values() -> Result<()> {
        let a = Arc::new(Int32Array::from(vec![1])) as ArrayRef;
        let b = Arc::new(Int64Array::from(vec![i64::MAX])) as ArrayRef;
        let first = RecordBatch::try_from_iter([("a", a.clone()), ("b", a.clone())])?;
        let renamed = RecordBatch::try_from_iter([("b", a.clone()), ("a", a.clone())])?;
        let widened = RecordBatch::try_from_iter([("a", b), ("b", a)])?;
        assert!(one_schema(vec![first.clone(), renamed]).is_err());
        assert!(one_schema(vec![first, widened]).is_err());
        Ok(())
    }
}
