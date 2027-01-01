//! Async insert in the server: the [`Buffer`] of `lakeserve-ingest`, which sessions reach as a
//! session extension, and the commit it calls, an ordinary insert plan run through the job runner
//! of a session the server owns.
//!
//! A statement whose plan is an append that may be buffered (see
//! [`lakeserve_logical_plan::append`]) runs its rows, cast and fitted to the table, in its own
//! session: anything that one statement's rows can fail on fails there, for that statement only.
//! It then gives back its place among the admitted requests and hands the rows to the buffer,
//! which commits them with the other statements' rows for the table and answers each once the
//! commit has ended. Spark Connect, PostgreSQL and HTTP statements all come here, through
//! [`buffered`], and `POST /v1/ingest` through [`buffered_rows`].

use std::collections::HashSet;
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use datafusion::arrow::array::{Array, AsArray, RecordBatch};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Int64Type, Schema, SchemaRef};
use datafusion::common::utils::memory::RecordBatchMemoryCounter;
use datafusion::common::{DataFusionError, Result, ScalarValue, internal_err};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};
use datafusion::logical_expr::{Expr, LogicalPlan};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::common::collect;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::prelude::SessionContext;
use futures::TryStreamExt;
use lakeserve_catalog::manager::CatalogManager;
use lakeserve_common::config::InsertConfig;
use lakeserve_common_datafusion::catalog::TableSchemaVersion;
use lakeserve_common_datafusion::command::CommandOutput;
use lakeserve_common_datafusion::error::{
    CommitStateUnknownError, CommonErrorCause, UnavailableError,
};
use lakeserve_common_datafusion::extension::{SessionExtension, SessionExtensionAccessor};
use lakeserve_common_datafusion::session::job::JobService;
use lakeserve_execution::options::LakeserveOptions;
use lakeserve_iceberg::buffered_append::{self, CommitConflict, buffered_append};
use lakeserve_iceberg::file_counts::FileCounts;
use lakeserve_iceberg::physical_plan::commit::commit_exec::{IcebergCommitExec, StagedAppend};
pub use lakeserve_ingest::BufferStats;
use lakeserve_ingest::{
    Append, BatchPolicy, Buffer, BufferOptions, Committed, FittedRows, InsertError, InsertPressure,
    Pressure, Reserve, Staged, TableKey, Work,
};
use lakeserve_logical_plan::append::{AppendNode, BufferableAppend, as_write};
use lakeserve_maintenance::{Policy, insert_pressure};
use lakeserve_maintenance_service::{MaintenanceService, Sessions};
use lakeserve_memory::Tracked;
use lakeserve_plan::resolver::PlanResolver;
use lakeserve_plan::{NamedPlan, plan_replannable};
use lakeserve_session::session_manager::SessionManager;
use lakeserve_source::append::ProducerBatch;
use uuid::Uuid;

use crate::entrypoint::AdmissionControl;
use crate::error::SparkResult;
use crate::maintenance::ServerSessions;
use crate::query_events::Execution;
use crate::session::SparkSession;

/// The user that the server's own session for commits runs as.
const USER_ID: &str = "lakeserve-insert";

/// Work below this many bytes runs where it is, as it costs less than handing it over.
pub const SMALL_WORK: usize = 64 << 10;

/// How a server of `config` buffers its inserts.
pub fn buffer_options(config: &InsertConfig) -> BufferOptions {
    let size = |bytes: u64| usize::try_from(bytes).unwrap_or(usize::MAX);
    BufferOptions {
        adaptive: config.adaptive,
        interval: Duration::from_millis(config.interval_ms),
        commit_size: size(config.commit_size),
        max_size: size(config.buffer_size),
        ..BufferOptions::default()
    }
}

/// What the buffer works through once the server has started.
#[derive(Clone)]
struct Started {
    sessions: Arc<ServerSessions>,
    file_counts: Arc<FileCounts>,
    maintenance: Weak<MaintenanceService>,
}

/// The server's buffer of inserted rows, which every session reaches as a session extension.
pub struct AsyncInserts {
    buffer: Buffer<SessionAppend>,
    producers: Mutex<HashSet<(Uuid, Uuid)>>,
    /// The commits' session, once the server's sessions exist.
    sessions: Arc<Mutex<Option<Started>>>,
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
        let sessions = Arc::default();
        let append = SessionAppend {
            sessions: Arc::clone(&sessions),
            admission,
        };
        let pressure = FilePressure::new(Arc::clone(&sessions));
        let memory = Box::new(PoolReserve(
            MemoryConsumer::new("buffered inserts").register(memory_pool),
        ));
        Arc::new(Self {
            producers: Mutex::default(),
            buffer: Buffer::new(append, Box::new(pressure), memory, options),
            sessions,
        })
    }

    /// Lets the buffer commit through `sessions`, the server's, and push back on inserts into
    /// tables that Lakeserve maintains as their backlog of small files in `file_counts` grows.
    pub fn start(
        &self,
        sessions: SessionManager,
        file_counts: Arc<FileCounts>,
        maintenance: Weak<MaintenanceService>,
    ) {
        self.sessions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get_or_insert(Started {
                sessions: Arc::new(ServerSessions::for_user(
                    sessions.for_background_jobs(),
                    USER_ID,
                )),
                file_counts,
                maintenance,
            });
    }

    /// Stops taking rows, commits what is buffered and returns once every statement is answered.
    pub async fn close(&self) {
        self.buffer.close().await;
        self.sessions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
    }

    pub fn stats(&self) -> BufferStats {
        self.buffer.stats()
    }

    /// The most bytes of rows the buffer holds over all tables.
    pub fn max_size(&self) -> usize {
        self.buffer.options().max_size
    }

    /// Avoid mixing two attempts for one producer into the same writer. This
    /// is only admission control. After disconnects or across coordinators the
    /// table's commit still checks every sequence independently.
    pub(crate) fn claim(&self, table: Uuid, producer: Uuid) -> Result<impl Drop + '_> {
        struct Claim<'a>(&'a AsyncInserts, (Uuid, Uuid));
        impl Drop for Claim<'_> {
            fn drop(&mut self) {
                self.0
                    .producers
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .remove(&self.1);
            }
        }
        let key = (table, producer);
        if !self
            .producers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(key)
        {
            return Err(DataFusionError::External(Box::new(UnavailableError {
                message: "producer has an insert in flight".into(),
                admission_reason: Some("INSERT_REFUSED"),
                retry_after: Some(self.buffer.options().retry_after),
            })));
        }
        Ok(Claim(self, key))
    }

    /// Hold the target's place before receiving any data. Its policy is
    /// resolved again when fitting, along with the schema and table identity.
    pub(crate) fn upload(
        &self,
        key: &TableKey,
        properties: &[(String, String)],
        bytes: usize,
    ) -> Result<Upload> {
        let limit = self.max_size();
        if bytes > limit {
            return Err(UploadTooLarge(limit).into());
        }
        let policy = self
            .buffer
            .options()
            .for_table(properties)
            .map_err(DataFusionError::Plan)?;
        let input = self
            .buffer
            .begin_input(key, policy, bytes)
            .map_err(insert_error)?;
        Ok(Upload {
            input,
            limit,
            batch: None,
        })
    }

    pub(crate) async fn closing(&self) -> DataFusionError {
        self.buffer.closing().await;
        insert_error(InsertError::Closed)
    }

    /// The identity under which the work of inserts into `table` is ranked.
    pub(crate) fn work(&self, table: &TableKey) -> Option<Arc<Work>> {
        self.buffer.work(table)
    }
}

/// A request that can never fit should be split, even on an idle server.
#[derive(Debug, thiserror::Error)]
#[error("the insert needs more than {0} bytes")]
pub(crate) struct UploadTooLarge(pub usize);

impl From<UploadTooLarge> for DataFusionError {
    fn from(error: UploadTooLarge) -> Self {
        Self::External(Box::new(error))
    }
}

pub(crate) struct Upload {
    pub(crate) batch: Option<ProducerBatch>,
    input: lakeserve_ingest::Input<SessionAppend>,
    limit: usize,
}

impl Upload {
    pub(crate) fn resize(&mut self, bytes: usize, live: usize) -> Result<()> {
        if bytes > self.limit {
            return Err(UploadTooLarge(self.limit).into());
        }
        self.input.resize(bytes, live).map_err(insert_error)
    }

    async fn fit(
        &mut self,
        ctx: &SessionContext,
        work: &Arc<Work>,
        plan: LogicalPlan,
        decoded: Vec<RecordBatch>,
    ) -> Result<Vec<RecordBatch>> {
        if let Some(batches) = projected_rows(&plan, &decoded) {
            return Ok(batches);
        }
        // Casts may allocate new columns alongside the decoded ones. Keep
        // the originals alive until the counter has seen all their aliases,
        // including slices across batches.
        let mut memory = RecordBatchMemoryCounter::new();
        for batch in &decoded {
            memory.count_batch_with_array_overhead(batch);
        }
        let live = memory.memory_usage();
        let mut stream = execute_plan(&with_work(ctx, work), plan).await?;
        let mut batches = vec![];
        while let Some(batch) = stream.try_next().await? {
            memory.count_batch_with_array_overhead(&batch);
            self.resize(memory.memory_usage() - live, live)?;
            batches.push(batch);
        }
        Ok(batches)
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
    if let Ok(local) = ctx.extension::<crate::local_insert::LocalInserts>() {
        return crate::local_insert::buffered_local(ctx, local, plan).await;
    }
    let enabled = LakeserveOptions::of(ctx.state_ref().read().config().options())?.async_insert;
    if !enabled {
        return Ok(None);
    }
    let Some(prepared) = prepare(ctx, plan)? else {
        return Ok(None);
    };
    let output = prepared.output;
    let schema = output.schema();
    let ctx = ctx.clone();
    let table_query = lakeserve_memory::current().map(|_| prepared.work.query());
    let answer = async move {
        let fit = prepared.run(&ctx, execution, None);
        let (rows, _) = match table_query {
            Some(query) => Tracked::gated(fit, query).await?,
            None => fit.await?,
        };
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

/// Run the append resolved against the HTTP request's decoded batches. Drop the plan
/// before waiting for publication so it cannot keep the original IPC buffers alive
/// after a cast has replaced them.
pub(crate) async fn buffered_rows(
    ctx: &SessionContext,
    resolver: PlanResolver<'_>,
    table: &[String],
    schema: SchemaRef,
    decoded: Vec<RecordBatch>,
    upload: Upload,
    execution: Weak<Execution>,
) -> SparkResult<Option<(u64, Option<Committed>)>> {
    let plan = resolver
        .resolve_append(table, schema, decoded.clone())
        .await?;
    let Some(prepared) = prepare(ctx, &plan)? else {
        return Ok(None);
    };
    drop(plan);
    Ok(Some(
        prepared
            .run(ctx, execution, Some((upload, decoded)))
            .await?,
    ))
}

/// A matching HTTP payload usually needs only column aliases. Prove that the resolved
/// input is the original scan with every column in place. The only other operations
/// allowed are widening nullability and changing the Arrow representation of the same
/// string or binary values. As in `one_schema`, the grouped append accepts either
/// representation. All other plans (including checks and casts) run in full.
fn projected_rows(input: &LogicalPlan, decoded: &[RecordBatch]) -> Option<Vec<RecordBatch>> {
    let view_cast = |source: &DataType, target: &DataType| {
        matches!(
            (source, target),
            (DataType::Utf8, DataType::Utf8View) | (DataType::Binary, DataType::BinaryView)
        )
    };
    let output = input.schema().as_arrow();
    // Nested fields can require element-level assignment and validation.
    if output
        .fields()
        .iter()
        .any(|field| field.data_type().is_nested())
    {
        return None;
    }
    let mut plan = input;
    while let LogicalPlan::Projection(projection) = plan {
        let source = projection.input.schema();
        if projection.expr.len() != source.fields().len() {
            return None;
        }
        for (i, expr) in projection.expr.iter().enumerate() {
            let mut expr = expr;
            if let Expr::Alias(alias) = expr {
                expr = &alias.expr;
            }
            // PlanResolver::make_nullable_if_needed emits CASE WHEN true THEN col ELSE NULL.
            if let Expr::Case(case) = expr {
                let [(when, then)] = case.when_then_expr.as_slice() else {
                    return None;
                };
                if case.expr.is_some()
                    || !matches!(
                        when.as_ref(),
                        Expr::Literal(ScalarValue::Boolean(Some(true)), _)
                    )
                    || !matches!(case.else_expr.as_deref(), Some(Expr::Literal(value, _)) if value.is_null())
                {
                    return None;
                }
                expr = then;
            }
            if let Expr::Cast(cast) = expr {
                if !view_cast(source.field(i).data_type(), cast.field.data_type()) {
                    return None;
                }
                expr = &cast.expr;
            }
            let Expr::Column(column) = expr else {
                return None;
            };
            if source.index_of_column(column).ok()? != i {
                return None;
            }
        }
        plan = &projection.input;
    }
    let LogicalPlan::TableScan(scan) = plan else {
        return None;
    };
    if scan.projection.is_some() || !scan.filters.is_empty() || scan.fetch.is_some() {
        return None;
    }
    // Use table field names, nullability and metadata, retaining only the input's
    // storage types. No allocation for the values and no split into execution batches.
    let fields = output
        .fields()
        .iter()
        .zip(plan.schema().fields())
        .map(|(target, source)| {
            if target.data_type() == source.data_type() {
                Some(Arc::clone(target))
            } else if view_cast(source.data_type(), target.data_type()) {
                Some(Arc::new(
                    target
                        .as_ref()
                        .clone()
                        .with_data_type(source.data_type().clone()),
                ))
            } else {
                None
            }
        })
        .collect::<Option<Vec<_>>>()?;
    let schema = Arc::new(Schema::new_with_metadata(fields, output.metadata().clone()));
    decoded
        .iter()
        .map(|batch| RecordBatch::try_new(Arc::clone(&schema), batch.columns().to_vec()).ok())
        .collect()
}

/// Work is assigned before reading the HTTP body. The schema lookup already identified
/// the table, so assigning its work needs no extra catalog read or empty insert plan.
pub(crate) fn table_work(
    ctx: &SessionContext,
    inserts: &AsyncInserts,
    table: &[String],
    version: TableSchemaVersion,
) -> Result<(TableKey, Arc<Work>)> {
    let name = ctx
        .extension::<CatalogManager>()?
        .resolve_fully_qualified_object_name(table)
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let (uuid, schema_id) = version;
    let key = TableKey {
        uuid,
        schema_id,
        name,
    };
    let work = inserts
        .work(&key)
        .ok_or_else(|| insert_error(InsertError::Closed))?;
    Ok((key, work))
}

/// An append that the buffer of the session takes, with what it needs to run.
struct Prepared {
    inserts: Arc<AsyncInserts>,
    key: TableKey,
    policy: BatchPolicy,
    work: Arc<Work>,
    input: LogicalPlan,
    output: CommandOutput,
}

/// The append that `plan` makes, to an Iceberg table or to a source's, if a server may buffer it.
pub(crate) fn bufferable_append(plan: &LogicalPlan) -> Option<BufferableAppend<'_>> {
    match as_write::<AppendNode>(plan) {
        Some(append) => append.bufferable(),
        None => buffered_append::bufferable_append(plan),
    }
}

fn prepare(ctx: &SessionContext, plan: &LogicalPlan) -> Result<Option<Prepared>> {
    let Ok(inserts) = ctx.extension::<AsyncInserts>() else {
        return Ok(None);
    };
    let Some(append) = bufferable_append(plan) else {
        return Ok(None);
    };
    // The buffer commits in a session of its own, which has to have the table.
    let catalog = ctx
        .extension::<CatalogManager>()?
        .catalog_of(append.table)
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    if catalog.is_of_one_session() {
        return Ok(None);
    }
    let policy = inserts
        .buffer
        .options()
        .for_table(append.properties)
        .map_err(DataFusionError::Plan)?;
    let (key, work) = table_work(ctx, &inserts, append.table, append.version)?;
    Ok(Some(Prepared {
        inserts,
        key,
        policy,
        work,
        input: append.input.clone(),
        output: append.output,
    }))
}

impl Prepared {
    /// Runs the statement's rows in its session, as work of the table, and hands them to the
    /// buffer once they fit the table, giving back the execution's place meanwhile. Rows that
    /// exceed this table's buffer limit commit on their own, in the session.
    async fn run(
        self,
        ctx: &SessionContext,
        execution: Weak<Execution>,
        source: Option<(Upload, Vec<RecordBatch>)>,
    ) -> Result<(u64, Option<Committed>)> {
        let Self {
            inserts,
            key,
            policy,
            work,
            input,
            output: _,
        } = self;
        let (batches, mut upload) = match source {
            Some((mut upload, decoded)) => {
                let batches = upload.fit(ctx, &work, input, decoded).await?;
                (batches, Some(upload))
            }
            None => (run_plan(&with_work(ctx, &work), input).await?, None),
        };
        let batches: Vec<_> = batches.into_iter().filter(|b| b.num_rows() > 0).collect();
        let rows: u64 = batches.iter().map(|b| b.num_rows() as u64).sum();
        let mut checkpoint = upload.as_mut().and_then(|u| u.batch.take());
        if let Some(batch) = &mut checkpoint {
            if rows == 0 {
                return Err(DataFusionError::Plan(
                    "a producer batch must have at least one row".into(),
                ));
            }
            batch.rows = rows;
        }
        if rows == 0 {
            return Ok((0, None));
        }
        let fitted = FittedRows::new(batches);
        if let Some(upload) = &mut upload {
            upload.resize(fitted.bytes(), 0)?;
        }
        let report = |error| report_conflict(error, inserts.buffer.options().retry_after);
        if fitted.bytes() > policy.buffer_bytes {
            inserts
                .buffer
                .check_direct_insert(&key)
                .await
                .map_err(insert_error)?;
            let ctx = with_work(ctx, &work);
            let snapshot_id = commit_rows(
                &ctx,
                &key,
                fitted.into_batches(),
                checkpoint.into_iter().collect(),
            )
            .await
            .map_err(report)?;
            return Ok((rows, Some(Committed { snapshot_id })));
        }
        if let Some(execution) = execution.upgrade() {
            execution.release_admission();
        }
        let committed = match upload {
            Some(upload) => {
                upload
                    .input
                    .insert_with_checkpoint(policy, fitted, rows, checkpoint)
                    .await
            }
            None => {
                inserts
                    .buffer
                    .insert_with_policy(&key, policy, fitted, rows)
                    .await
            }
        };
        if let Ok(catalogs) = ctx.extension::<CatalogManager>() {
            let _ = catalogs.table_written(&key.name);
        }
        match committed {
            Ok(committed) => Ok((rows, Some(committed))),
            Err(e) => Err(report(insert_error(e))),
        }
    }
}

/// The ordinary job runner has finished. Offer a retry to the client only on a
/// definite conflict. In particular, never replay the append inside the runner or
/// convert an unknown outcome to a refusal, even if one cause was a conflict.
fn report_conflict(error: DataFusionError, retry_after: Duration) -> DataFusionError {
    if matches!(CommonErrorCause::retryable_root(&error),
        Some(DataFusionError::External(cause)) if cause.is::<CommitConflict>())
    {
        return DataFusionError::External(Box::new(UnavailableError {
            message: error.to_string(),
            retry_after: Some(retry_after),
            admission_reason: Some("INSERT_CONFLICT"),
        }));
    }
    error
}

/// Keep a lost writer's unknown outcome distinct from a safe refusal.
fn insert_error(error: InsertError<DataFusionError>) -> DataFusionError {
    let retry_after = match error {
        InsertError::Commit(e) => return DataFusionError::Shared(e),
        InsertError::CommitStateUnknown => {
            return DataFusionError::External(Box::new(CommitStateUnknownError(error.to_string())));
        }
        InsertError::Busy { retry_after, .. } => Some(retry_after),
        InsertError::Closed | InsertError::WriterStopped => None,
    };
    DataFusionError::External(Box::new(UnavailableError {
        message: error.to_string(),
        retry_after,
        admission_reason: Some("INSERT_REFUSED"),
    }))
}

/// The session of `ctx`, with its queries run as queries of `work`.
pub(crate) fn with_work(ctx: &SessionContext, work: &Arc<Work>) -> SessionContext {
    let mut state = ctx.state();
    state.config_mut().set_extension(Arc::clone(work));
    SessionContext::new_with_state(state)
}

/// Plans `plan` and runs it to its end through the session's job runner.
pub(crate) async fn run_plan(ctx: &SessionContext, plan: LogicalPlan) -> Result<Vec<RecordBatch>> {
    collect(execute_plan(ctx, plan).await?).await
}

async fn execute_plan(
    ctx: &SessionContext,
    plan: LogicalPlan,
) -> Result<SendableRecordBatchStream> {
    let (physical, ..) = plan_replannable(ctx, NamedPlan { plan, fields: None })
        .await
        .map_err(plan_error)?;
    ctx.extension::<JobService>()?
        .runner()
        .execute(ctx, physical)
        .await
}

fn plan_error(error: lakeserve_plan::error::PlanError) -> DataFusionError {
    match error {
        lakeserve_plan::error::PlanError::DataFusionError(e) => e,
        e => DataFusionError::Plan(e.to_string()),
    }
}

/// Runs `f` under the CPU slots unless its known size is small.
pub(crate) async fn run_as_work<R: Send + 'static>(
    work: &Arc<Work>,
    size: Option<usize>,
    f: impl FnOnce() -> R + Send + 'static,
) -> Result<R> {
    if size.is_some_and(|n| n < SMALL_WORK) {
        return Ok(f());
    }
    let query = work.query();
    tokio_util::task::AbortOnDropHandle::new(tokio::spawn(Tracked::gated(
        async move { f() },
        query,
    )))
    .await
    .map_err(|e| DataFusionError::ExecutionJoin(Box::new(e)))
}

/// Commits buffered rows with an ordinary insert plan, in a session the server owns, through its
/// job runner.
struct SessionAppend {
    sessions: Arc<Mutex<Option<Started>>>,
    admission: AdmissionControl,
}

impl SessionAppend {
    /// The server's session for commits, created again if it was closed.
    async fn session(&self) -> Result<SessionContext> {
        let Some(Started { sessions, .. }) = self
            .sessions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
        else {
            return internal_err!("the server's sessions have not started");
        };
        sessions.session().await
    }
}

/// Rows prepared for one commit.
enum StagedRows {
    Files(Box<StagedAppend>),
    /// The rows themselves, for a source that writes and commits them in one call.
    Rows(Vec<RecordBatch>),
}

fn staged_rows(rows: Vec<RecordBatch>) -> Staged<StagedRows> {
    let mut memory = RecordBatchMemoryCounter::new();
    for batch in &rows {
        memory.count_batch_with_array_overhead(batch);
    }
    Staged {
        count: 0,
        bytes: memory.memory_usage(),
        data_bytes: 0,
        unfilled_file_target: None,
        files: StagedRows::Rows(rows),
    }
}

#[async_trait]
impl Append for SessionAppend {
    type Error = DataFusionError;
    type Files = StagedRows;
    type Checkpoint = ProducerBatch;

    async fn admit(&self) -> Result<Box<dyn Send + Sync>> {
        (self.admission)(None).await
    }

    async fn write(
        &self,
        table: &TableKey,
        work: &Arc<Work>,
        batches: Vec<RecordBatch>,
        previous: Option<Self::Files>,
    ) -> Result<Staged<Self::Files>> {
        let ctx = with_work(&self.session().await?, work);
        let previous = match previous {
            Some(StagedRows::Rows(mut rows)) => {
                rows.extend(batches);
                return Ok(staged_rows(rows));
            }
            Some(StagedRows::Files(files)) => Some(*files),
            None => None,
        };
        let rows = batches.iter().map(|b| b.num_rows() as u64).sum();
        let plan = resolve_append(&ctx, table, batches.clone()).await?;
        if as_write::<AppendNode>(&plan).is_some() {
            return Ok(staged_rows(batches));
        }
        drop(batches);
        let plan = buffered_append(plan, table.uuid, previous.as_ref())?;
        let physical = physical_plan(&ctx, plan).await?;
        let files = StagedAppend::write(previous, &ctx, physical, rows).await?;
        Ok(Staged {
            count: files.file_count(),
            bytes: files.bytes(),
            data_bytes: files.data_bytes(),
            unfilled_file_target: files.unfilled_file_target(),
            files: StagedRows::Files(Box::new(files)),
        })
    }

    async fn publish(
        &self,
        table: &TableKey,
        work: &Arc<Work>,
        files: Self::Files,
        checkpoints: Vec<ProducerBatch>,
    ) -> Result<i64> {
        let ctx = with_work(&self.session().await?, work);
        match files {
            StagedRows::Files(files) => run_commit(&ctx, files.into_commit(checkpoints)?).await,
            StagedRows::Rows(rows) => commit_rows(&ctx, table, rows, checkpoints).await,
        }
    }

    async fn append(
        &self,
        table: &TableKey,
        work: &Arc<Work>,
        batches: Vec<RecordBatch>,
        checkpoints: Vec<ProducerBatch>,
    ) -> Result<i64> {
        let ctx = with_work(&self.session().await?, work);
        commit_rows(&ctx, table, batches, checkpoints).await
    }
}

/// Commits `batches` to `table` in the session of `ctx` with an ordinary insert plan, provided
/// that the table still has the UUID of `table`, and answers the snapshot that holds them.
pub(crate) async fn commit_rows(
    ctx: &SessionContext,
    table: &TableKey,
    batches: Vec<RecordBatch>,
    checkpoints: Vec<ProducerBatch>,
) -> Result<i64> {
    let rows = batches.iter().map(|b| b.num_rows() as u64).sum();
    let plan = resolve_append(ctx, table, batches).await?;
    let plan = if let Some(append) = as_write::<AppendNode>(&plan) {
        physical_plan(ctx, append.buffered(checkpoints)).await?
    } else {
        let plan = physical_plan(ctx, buffered_append(plan, table.uuid, None)?).await?;
        IcebergCommitExec::with_checkpoints(plan, rows, checkpoints)?
    };
    run_commit(ctx, plan).await
}

async fn run_commit(ctx: &SessionContext, plan: Arc<dyn ExecutionPlan>) -> Result<i64> {
    let stream = ctx
        .extension::<JobService>()?
        .runner()
        .execute(ctx, plan)
        .await?;
    committed_snapshot(&collect(stream).await?)
}

async fn resolve_append(
    ctx: &SessionContext,
    table: &TableKey,
    batches: Vec<RecordBatch>,
) -> Result<LogicalPlan> {
    let (schema, batches) = one_schema(batches)?;
    let config = ctx
        .extension::<SparkSession>()?
        .plan_config()
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let plan = PlanResolver::new(ctx, config)
        .with_buffered_target((table.uuid, table.schema_id))
        .resolve_append(&table.name, schema, batches)
        .await
        .map_err(plan_error)?;
    if bufferable_append(&plan).is_none() {
        return Err(DataFusionError::Plan(format!(
            "{} is no longer a table that buffered inserts append to",
            table.name.join(".")
        )));
    }
    Ok(plan)
}

async fn physical_plan(ctx: &SessionContext, plan: LogicalPlan) -> Result<Arc<dyn ExecutionPlan>> {
    let (physical, ..) = plan_replannable(ctx, NamedPlan { plan, fields: None })
        .await
        .map_err(plan_error)?;
    Ok(physical)
}

fn committed_snapshot(answer: &[RecordBatch]) -> Result<i64> {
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
    sessions: Arc<Mutex<Option<Started>>>,
    known: moka::sync::Cache<TableKey, Arc<PressureEntry>>,
}

/// A refusal can be followed by hundreds of concurrent retries. Share a catalog read
/// across overlapping checks, while still checking again after an external compaction.
/// Keep the previous result readable during the refresh, including a previous Reject.
#[derive(Default)]
struct PressureEntry {
    known: Mutex<Option<InsertPressure>>,
    refreshed: tokio::sync::Mutex<Option<Instant>>,
}

impl PressureEntry {
    fn current(&self) -> Option<InsertPressure> {
        *self.known.lock().unwrap_or_else(PoisonError::into_inner)
    }

    async fn refresh(&self, read: impl Future<Output = Option<InsertPressure>>) -> InsertPressure {
        let started = Instant::now();
        let mut refreshed = self.refreshed.lock().await;
        if refreshed.is_some_and(|at| at >= started) {
            return self.current().unwrap_or(InsertPressure::None);
        }
        let pressure = read.await;
        *self.known.lock().unwrap_or_else(PoisonError::into_inner) = pressure;
        *refreshed = Some(Instant::now());
        pressure.unwrap_or(InsertPressure::None)
    }
}

#[async_trait]
impl Pressure for FilePressure {
    fn current(&self, table: &TableKey) -> Option<InsertPressure> {
        self.known.get(table)?.current()
    }

    async fn refresh(&self, table: &TableKey) -> InsertPressure {
        let entry = self.known.get_with_by_ref(table, Arc::default);
        entry
            .refresh(async {
                match self.read(table).await {
                    Ok(pressure) => Some(pressure),
                    Err(e) => {
                        log::debug!("the file counts of {table} could not be read: {e}");
                        None
                    }
                }
            })
            .await
    }
}

impl FilePressure {
    fn new(sessions: Arc<Mutex<Option<Started>>>) -> Self {
        let limits = lakeserve_iceberg::cache::IcebergMetadataCacheOptions::default();
        Self {
            sessions,
            known: moka::sync::Cache::builder()
                .max_capacity(limits.snapshot_max_entries)
                .time_to_idle(limits.snapshot_max_idle)
                .build(),
        }
    }

    async fn read(&self, table: &TableKey) -> Result<InsertPressure> {
        let Some(Started {
            sessions,
            file_counts,
            maintenance,
        }) = self
            .sessions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
        else {
            return Ok(InsertPressure::None);
        };
        let ctx = sessions.session().await?;
        let Some(counts) = file_counts
            .refresh_for_inserts(&ctx, &table.name, table.uuid)
            .await?
        else {
            return Ok(InsertPressure::None);
        };
        let pressure = insert_pressure(&counts, &Policy::for_table(&counts.properties));
        if !matches!(pressure, InsertPressure::None)
            && let Some(service) = maintenance.upgrade()
        {
            service.on_insert_pressure(&counts, pressure);
        }
        Ok(pressure)
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{ArrayRef, Int32Array, Int64Array};
    use uuid::Uuid;

    use super::*;

    #[test]
    fn an_unknown_outcome_never_gets_the_shared_conflicts_retry_hint() {
        let stopped = insert_error(InsertError::WriterStopped);
        assert!(UnavailableError::caused(&stopped));
        let lost = insert_error(InsertError::CommitStateUnknown);
        assert!(!UnavailableError::caused(&lost));
        assert!(matches!(
            CommonErrorCause::new(&lost),
            CommonErrorCause::CommitStateUnknown(_)
        ));

        let conflict = || {
            DataFusionError::Shared(Arc::new(DataFusionError::External(Box::new(
                CommitConflict(5),
            ))))
        };
        let delay = Duration::from_secs(1);
        let retry = report_conflict(conflict(), delay);
        let refusal = UnavailableError::of(&retry);
        assert_eq!(
            refusal.and_then(|r| r.admission_reason),
            Some("INSERT_CONFLICT")
        );
        assert_eq!(refusal.and_then(|r| r.retry_after), Some(delay));

        let errors = DataFusionError::Collection(vec![
            conflict(),
            DataFusionError::External(Box::new(CommitStateUnknownError("no response".into()))),
        ]);
        let error = report_conflict(errors, delay);
        assert!(!UnavailableError::caused(&error));
        assert!(matches!(
            CommonErrorCause::new(&error),
            CommonErrorCause::CommitStateUnknown(_)
        ));
    }

    #[tokio::test]
    async fn overlapping_retries_share_a_read_and_a_cancelled_check_can_be_retried() {
        use futures::FutureExt;

        let entry = PressureEntry::default();
        let reject = InsertPressure::Reject {
            retry_after: Duration::from_secs(1),
        };
        let (resume, pause) = tokio::sync::oneshot::channel();
        let mut first = Box::pin(entry.refresh(async {
            let _ = pause.await;
            Some(reject)
        }));
        assert!((&mut first).now_or_never().is_none());
        let mut others: Vec<_> = (0..100)
            .map(|_| Box::pin(entry.refresh(async { None })))
            .collect();
        for other in &mut others {
            assert!(other.now_or_never().is_none());
        }
        let _ = resume.send(());
        assert_eq!(first.await, reject);
        for other in others {
            assert_eq!(other.await, reject);
        }
        assert!(
            entry
                .refresh(std::future::pending())
                .now_or_never()
                .is_none()
        );
        assert_eq!(entry.current(), Some(reject));
        assert_eq!(
            entry.refresh(async { Some(InsertPressure::None) }).await,
            InsertPressure::None
        );
        assert_eq!(entry.current(), Some(InsertPressure::None));
    }

    #[test]
    fn dropped_pressured_tables_do_not_accumulate() {
        let pressure = FilePressure::new(Arc::default());
        let limit =
            lakeserve_iceberg::cache::IcebergMetadataCacheOptions::default().snapshot_max_entries;
        let keys: Vec<_> = (0..=limit)
            .map(|_| TableKey {
                uuid: Uuid::new_v4(),
                name: vec![],
                schema_id: 0,
            })
            .collect();
        for key in &keys {
            pressure.known.insert(
                key.clone(),
                Arc::new(PressureEntry {
                    known: Mutex::new(Some(InsertPressure::None)),
                    ..Default::default()
                }),
            );
        }
        pressure.known.run_pending_tasks();
        let retained = keys
            .iter()
            .filter(|key| pressure.current(key).is_some())
            .count();
        assert!(retained > 0 && retained <= limit as usize, "{retained}");
    }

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

    #[tokio::test]
    async fn decode_work_of_unknown_size_runs_for_the_table() -> Result<()> {
        let work = Work::new();
        assert!(run_as_work(&work, None, || lakeserve_memory::current().is_some()).await?);
        Ok(())
    }

    #[tokio::test]
    async fn cancelling_an_ingest_drops_its_queued_decode() {
        use futures::FutureExt;

        let (start, started) = tokio::sync::oneshot::channel();
        let work = Work::new();
        assert!(
            run_as_work(&work, None, move || start.send(()))
                .now_or_never()
                .is_none()
        );
        assert!(started.await.is_err());
    }
}
