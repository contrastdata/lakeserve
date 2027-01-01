use std::borrow::Cow;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::compute::concat_batches;
use datafusion::arrow::datatypes::{DataType, Schema};
use datafusion::prelude::SessionContext;
use fastrace::Span;
use fastrace::future::FutureExt;
use futures::stream;
use lakeserve_common::spec;
use lakeserve_common::telemetry::span_with_parent_or_root;
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;
use lakeserve_common_datafusion::history::timed;
use lakeserve_common_datafusion::scan::ScanBytes;
use lakeserve_common_datafusion::session::activity::ActivityTracker;
use lakeserve_common_datafusion::session::job::JobService;
use lakeserve_common_datafusion::session::user_defined_type::ClientUserDefinedTypes;
use lakeserve_logical_plan::observe::observations;
use lakeserve_plan::statement_text::statement_text;
use lakeserve_plan::{plan_statement, statement_plan};
use tonic::Status;
use tonic::codegen::tokio_stream::Stream;

use crate::error::{ProtoFieldExt, SparkError, SparkResult};
use crate::executor::{
    Executor, ExecutorBatch, ExecutorMetadata, ExecutorMode, ExecutorOutput, ExecutorOutputStream,
    Reports, ScanMeter, to_arrow_batch,
};
use crate::insert;
use crate::query_events::{Execution, QueryEvent};
use crate::service::config_manager::handle_sql_config;
use crate::session::SparkSession;
use crate::spark::connect::execute_plan_response::{
    ResponseType, ResultComplete, SqlCommandResult,
};
use crate::spark::connect::{
    CachedRemoteRelation, CheckpointCommand, CheckpointCommandResult, CreateDataFrameViewCommand,
    ExecutePlanResponse, GetResourcesCommand, LocalRelation, MergeIntoTableCommand, Relation,
    RemoveCachedRemoteRelationCommand, Sql, SqlCommand, WriteOperation, WriteOperationV2, relation,
};

pub struct ExecutePlanResponseStream {
    session_id: String,
    /// The identity of the server's session, which a client checks to learn that the server lost
    /// the session it knew, as after a restart.
    server_side_session_id: String,
    operation_id: String,
    inner: ExecutorOutputStream,
    /// The execution whose responses this stream sends; `None` for a replay of one already over.
    execution: Option<Arc<Execution>>,
    /// The executor of an execution that cannot be reattached, which leaves its session with
    /// this stream.
    _registration: Option<Registration>,
}

/// An executor in its session, which it leaves once this is dropped unless kept.
struct Registration {
    spark: Arc<SparkSession>,
    executor: Arc<Executor>,
    kept: bool,
    /// Whether the execution got as far as running its plan, and so may have had effects: only
    /// then does the session keep its operation ID from being run again. One that failed before,
    /// as a plan that could not be resolved while the catalog was unavailable, a client may send
    /// again under the same ID.
    ran: bool,
}

impl Registration {
    fn keep(mut self) {
        self.kept = true;
    }
}

impl Drop for Registration {
    fn drop(&mut self) {
        if !self.kept {
            let _ = self.spark.discard_executor(&self.executor, self.ran);
        }
    }
}

impl ExecutePlanResponseStream {
    pub fn new(session_id: String, operation_id: String, inner: ExecutorOutputStream) -> Self {
        Self {
            server_side_session_id: session_id.clone(),
            session_id,
            operation_id,
            inner,
            execution: None,
            _registration: None,
        }
    }

    pub(crate) fn for_session(
        spark: &SparkSession,
        operation_id: String,
        inner: ExecutorOutputStream,
    ) -> Self {
        let mut stream = Self::new(spark.session_id().to_string(), operation_id, inner);
        stream.server_side_session_id = spark.server_side_session_id().to_string();
        stream
    }

    pub(crate) fn with_execution(mut self, execution: Option<Arc<Execution>>) -> Self {
        if let Some(execution) = &execution {
            execution.start();
        }
        self.execution = execution;
        self
    }
}

/// Records a response of a query, or the end of its stream, in the query's event.
fn record(event: &QueryEvent, response: Option<&Result<ExecutePlanResponse, Status>>) {
    match response {
        // A non-reattachable execution ends its stream without `ResultComplete`.
        None => event.complete(),
        Some(Err(status)) => event.fail(status.message()),
        Some(Ok(response)) => match &response.response_type {
            Some(ResponseType::ArrowBatch(batch)) => event.add_rows(batch.row_count),
            Some(ResponseType::ResultComplete(_)) => event.complete(),
            _ => {}
        },
    }
}

impl Stream for ExecutePlanResponseStream {
    type Item = Result<ExecutePlanResponse, Status>;

    fn poll_next(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<ExecutePlanResponse, Status>>> {
        let this = &mut *self;
        let polled = this.inner.as_mut().poll_next(cx);
        let interrupted = matches!(
            polled,
            Poll::Ready(Some(Err(SparkError::OperationCanceled)))
        );
        let poll: Poll<Option<Self::Item>> = polled.map(|poll| {
            poll.map(|item| {
                let item = item.map_err(Status::from)?;
                let mut response = ExecutePlanResponse::default();
                response.session_id.clone_from(&this.session_id);
                response
                    .server_side_session_id
                    .clone_from(&this.server_side_session_id);
                response.operation_id.clone_from(&this.operation_id);
                response.response_id = item.id;
                match item.batch {
                    ExecutorBatch::Heartbeat => {}
                    ExecutorBatch::ArrowBatch(batch) => {
                        response.response_type = Some(ResponseType::ArrowBatch(batch));
                    }
                    ExecutorBatch::SqlCommandResult(result) => {
                        response.response_type = Some(ResponseType::SqlCommandResult(*result));
                    }
                    ExecutorBatch::CheckpointCommandResult(result) => {
                        response.response_type =
                            Some(ResponseType::CheckpointCommandResult(*result));
                    }
                    ExecutorBatch::Schema(schema) => {
                        response.schema = Some(*schema);
                    }
                    ExecutorBatch::Metrics(metrics) => {
                        response.metrics = Some(*metrics);
                    }
                    ExecutorBatch::ObservedMetrics(metrics) => {
                        response.observed_metrics = metrics;
                    }
                    ExecutorBatch::Complete => {
                        response.response_type =
                            Some(ResponseType::ResultComplete(ResultComplete::default()));
                    }
                }
                crate::server::debug_redacted(&response);
                Ok(response)
            })
        });
        if let (Poll::Ready(response), Some(execution)) = (&poll, &this.execution) {
            if interrupted {
                execution.event().cancel();
            } else {
                record(execution.event(), response.as_ref());
            }
        }
        poll
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.inner.size_hint()
    }
}

async fn handle_execute_plan(
    ctx: &SessionContext,
    plan: spec::Plan,
    metadata: ExecutorMetadata,
    mode: ExecutorMode,
) -> SparkResult<ExecutePlanResponseStream> {
    let span = span_with_parent_or_root("handle_execute_plan");
    let spark = ctx.extension::<SparkSession>()?;
    let service = ctx.extension::<JobService>()?;
    let operation_id = metadata.operation_id.clone();
    let scans = match mode {
        ExecutorMode::Query => ctx
            .state_ref()
            .read()
            .config()
            .get_extension::<ScanBytes>()
            .map(ScanMeter::start),
        ExecutorMode::Command { .. } => None,
    };
    let reattachable = metadata.reattachable;
    let query = matches!(mode, ExecutorMode::Query);
    // As in Spark, interrupts find the execution while its plan is resolved and waits to run.
    // It leaves the session if it does not start, and once its response stream is dropped if it
    // cannot be reattached; one that can be leaves once released.
    let execution = metadata.execution.clone();
    let mut registration = Registration {
        executor: spark.add_executor(Executor::planning(metadata))?,
        spark: Arc::clone(&spark),
        kept: false,
        ran: false,
    };
    let executor = Arc::clone(&registration.executor);
    let mut observed = vec![];
    let stream = executor
        .unless_interrupted(async {
            if let Some(batch) = handle_sql_config(ctx, &plan).await? {
                let plan = ctx.read_batch(batch)?.create_physical_plan().await?;
                let span = Span::enter_with_parent("JobRunner::execute", &span);
                return Ok(service.runner().execute(ctx, plan).in_span(span).await?);
            }
            // Reuse the large-request planning identity for execution so planning CPU time counts
            // toward the statement's own fair share, unless the session already carries a `Work`.
            let with_request = || {
                lakeserve_memory::current()
                    .and_then(|memory| memory.work().cloned())
                    .filter(|_| {
                        ctx.state_ref()
                            .read()
                            .config()
                            .get_extension::<lakeserve_memory::Work>()
                            .is_none()
                    })
                    .map(|work| crate::insert::with_work(ctx, &work))
            };
            // A query keeps the state it is planned in from its logical plan on.
            let mut request_ctx = match &plan {
                spec::Plan::Query(_) => with_request(),
                spec::Plan::Command(_) => None,
            };
            let config = spark.plan_config()?;
            let plan = statement_plan(request_ctx.as_ref().unwrap_or(ctx), config, plan).await?;
            if let Some(resolved) = plan.resolved() {
                observed = observations(resolved)?;
            }
            // An append of the statement's own rows may be committed with others.
            if let Some(resolved) = plan.resolved()
                && let Some(stream) = insert::buffered(ctx, resolved, execution).await?
            {
                return Ok(stream);
            }
            if request_ctx.is_none() {
                request_ctx = with_request();
            }
            let run_ctx = request_ctx.as_ref().unwrap_or(ctx);
            // A run that fails for memory runs again on the plan made then, from what it saw.
            let (plan, replan, scope, timing) = plan_statement(run_ctx, plan).await?;
            let span = Span::enter_with_parent("JobRunner::execute", &span);
            // The runner decides what to evaluate first, prune and distribute by the estimates
            // the query was planned with.
            let stream = scope
                .run(service.runner().execute_replannable(run_ctx, plan, replan))
                .in_span(span)
                .await;
            // A query's run is timed, to keep what plans it faster.
            match (stream, timing.filter(|_| query)) {
                (Ok(stream), Some(run)) => Ok(timed(stream, run)),
                (Err(error), Some(run)) => {
                    run.failed();
                    Err(error.into())
                }
                (stream, None) => Ok(stream?),
            }
        })
        .await?;
    registration.ran = true;
    let _guard = span.set_local_parent();
    // A session that does not keep its client's user-defined types sends none.
    let types = ctx
        .extension::<ClientUserDefinedTypes>()
        .unwrap_or_default();
    let reports = Reports { scans, observed };
    executor.planned(stream, spark.options(), mode, reports, types)?;
    let rx = executor.start()?;
    let mut stream = ExecutePlanResponseStream::for_session(&spark, operation_id, rx);
    if reattachable {
        registration.keep();
    } else {
        stream._registration = Some(registration);
    }
    Ok(stream)
}

pub(crate) async fn handle_execute_relation(
    ctx: &SessionContext,
    relation: Relation,
    metadata: ExecutorMetadata,
) -> SparkResult<ExecutePlanResponseStream> {
    let spark = ctx.extension::<SparkSession>()?;
    let parsed = match &relation.rel_type {
        Some(rel_type @ relation::RelType::Sql(_)) => spark.take_parsed_query(rel_type)?,
        _ => None,
    };
    let plan = match parsed {
        Some(node) => spec::Plan::Query(spec::QueryPlan {
            node,
            plan_id: relation.common.and_then(|common| common.plan_id),
        }),
        None => relation.try_into()?,
    };
    handle_execute_plan(ctx, plan, metadata, ExecutorMode::Query).await
}

pub(crate) async fn handle_execute_write_operation(
    ctx: &SessionContext,
    write: WriteOperation,
    metadata: ExecutorMetadata,
) -> SparkResult<ExecutePlanResponseStream> {
    let plan = spec::Plan::Command(spec::CommandPlan::new(spec::CommandNode::Write(
        write.try_into()?,
    )));
    let mode = ExecutorMode::command();
    handle_execute_plan(ctx, plan, metadata, mode).await
}

pub(crate) async fn handle_execute_create_dataframe_view(
    ctx: &SessionContext,
    view: CreateDataFrameViewCommand,
    metadata: ExecutorMetadata,
) -> SparkResult<ExecutePlanResponseStream> {
    let plan = spec::Plan::Command(spec::CommandPlan::new(view.try_into()?));
    let mode = ExecutorMode::command();
    handle_execute_plan(ctx, plan, metadata, mode).await
}

pub(crate) async fn handle_execute_write_operation_v2(
    ctx: &SessionContext,
    write: WriteOperationV2,
    metadata: ExecutorMetadata,
) -> SparkResult<ExecutePlanResponseStream> {
    let plan = spec::Plan::Command(spec::CommandPlan::new(spec::CommandNode::WriteTo(
        write.try_into()?,
    )));
    let mode = ExecutorMode::command();
    handle_execute_plan(ctx, plan, metadata, mode).await
}

pub(crate) async fn handle_execute_merge_into_table_command(
    ctx: &SessionContext,
    command: MergeIntoTableCommand,
    metadata: ExecutorMetadata,
) -> SparkResult<ExecutePlanResponseStream> {
    let plan = spec::Plan::Command(spec::CommandPlan::new(command.try_into()?));
    let mode = ExecutorMode::command();
    handle_execute_plan(ctx, plan, metadata, mode).await
}

/// Handles execution of a SQL command.
/// If a string is sent over we convert it to a relation then convert it to a plan, then execute it.
pub(crate) async fn handle_execute_sql_command(
    ctx: &SessionContext,
    sql: SqlCommand,
    metadata: ExecutorMetadata,
) -> SparkResult<ExecutePlanResponseStream> {
    let spark = ctx.extension::<SparkSession>()?;
    let mut relation = if let Some(input) = sql.input {
        input
    } else {
        Relation {
            common: None,
            #[expect(deprecated)]
            rel_type: Some(relation::RelType::Sql(crate::spark::connect::Sql {
                query: sql.sql,
                args: sql.args,
                pos_args: sql.pos_args,
                named_arguments: sql.named_arguments,
                pos_arguments: sql.pos_arguments,
            })),
        }
    };
    // The client then uses the relation that it gets back, so a later `SET` does not change it.
    if let Some(relation::RelType::Sql(sql)) = &mut relation.rel_type
        && let Cow::Owned(text) = statement_text(ctx, &sql.query)?
    {
        sql.query = text;
    }
    let plan: spec::Plan = relation.clone().try_into()?;
    match plan {
        spec::Plan::Command(command) => {
            let has_result = !command.has_no_result();
            run_sql_command(ctx, command, metadata, move |schema| {
                has_result && !is_row_count(schema)
            })
            .await
        }
        spec::Plan::Query(query) => {
            if let Some(rel_type @ relation::RelType::Sql(_)) = &relation.rel_type {
                spark.keep_parsed_query(rel_type.clone(), query.node)?;
            }
            let result = ExecutorBatch::SqlCommandResult(Box::new(SqlCommandResult {
                relation: Some(relation),
            }));
            let mut output = vec![ExecutorOutput::new(result)];
            let operation_id = metadata.operation_id.clone();
            let rx: ExecutorOutputStream = if metadata.reattachable {
                output.push(ExecutorOutput::complete());
                let executor = Executor::completed(metadata, output);
                let rx = executor.start()?;
                spark.add_executor(executor)?;
                rx
            } else {
                Box::pin(stream::iter(output.into_iter().map(Ok)))
            };
            Ok(ExecutePlanResponseStream::for_session(
                &spark,
                operation_id,
                rx,
            ))
        }
    }
}

/// The text of a statement that an endpoint of this process runs.
pub(crate) enum SqlText {
    /// As a user wrote it in Spark's dialect, in which `${name}` is a setting of the session.
    Spark(String),
    /// Translated from another dialect, in which `${name}` means nothing.
    Translated(String),
}

impl SqlText {
    pub(crate) fn len(&self) -> usize {
        match self {
            Self::Spark(text) | Self::Translated(text) => text.len(),
        }
    }

    fn in_session(self, ctx: &SessionContext) -> SparkResult<String> {
        Ok(match self {
            Self::Spark(text) => statement_text(ctx, &text)?.into_owned(),
            Self::Translated(text) => text,
        })
    }
}

/// Runs a SQL statement in one execution: a command as a SQL command runs it, with its result as
/// a local relation, and a query by sending its rows.
pub(crate) async fn handle_execute_sql(
    ctx: &SessionContext,
    sql: SqlText,
    metadata: ExecutorMetadata,
) -> SparkResult<ExecutePlanResponseStream> {
    let relation = Relation {
        common: None,
        rel_type: Some(relation::RelType::Sql(Sql {
            query: sql.in_session(ctx)?,
            ..Default::default()
        })),
    };
    match relation.try_into()? {
        spec::Plan::Command(command) => {
            // Before it runs, as a command that fails may have changed the session by then.
            if !command.leaves_session_unchanged() {
                ctx.extension::<ActivityTracker>()?.keep();
            }
            handle_execute_sql_command_plan(ctx, command, metadata).await
        }
        plan @ spec::Plan::Query(_) => {
            handle_execute_plan(ctx, plan, metadata, ExecutorMode::Query).await
        }
    }
}

/// Whether a result of `schema` is the number of rows that a statement wrote: no type of Spark's is
/// unsigned.
fn is_row_count(schema: &Schema) -> bool {
    matches!(schema.fields().as_ref(), [field] if field.data_type() == &DataType::UInt64)
}

/// Runs the command of a SQL statement to its end, with its result as a local relation.
async fn handle_execute_sql_command_plan(
    ctx: &SessionContext,
    command: spec::CommandPlan,
    metadata: ExecutorMetadata,
) -> SparkResult<ExecutePlanResponseStream> {
    run_sql_command(ctx, command, metadata, |_| true).await
}

/// Runs the command of a SQL statement to its end, with its result as a local relation, which is
/// empty unless `is_shown` says of the result's schema that it is shown.
async fn run_sql_command(
    ctx: &SessionContext,
    command: spec::CommandPlan,
    metadata: ExecutorMetadata,
    is_shown: impl Fn(&Schema) -> bool + Send + 'static,
) -> SparkResult<ExecutePlanResponseStream> {
    let mode = ExecutorMode::command_with_completion(move |schema, data| {
        let data = match is_shown(&schema) {
            true => concat_batches(&schema, data.iter())?,
            false => RecordBatch::new_empty(Arc::new(Schema::empty())),
        };
        let relation = Relation {
            common: None,
            rel_type: Some(relation::RelType::LocalRelation(LocalRelation {
                data: Some(to_arrow_batch(&data)?.data),
                schema: None,
            })),
        };
        Ok(Some(ExecutorOutput::new(ExecutorBatch::SqlCommandResult(
            Box::new(SqlCommandResult {
                relation: Some(relation),
            }),
        ))))
    });
    handle_execute_plan(ctx, spec::Plan::Command(command), metadata, mode).await
}

pub(crate) async fn handle_execute_get_resources_command(
    _ctx: &SessionContext,
    _resource: GetResourcesCommand,
    _metadata: ExecutorMetadata,
) -> SparkResult<ExecutePlanResponseStream> {
    Err(SparkError::todo("get resources command"))
}

pub(crate) async fn handle_execute_checkpoint_command(
    ctx: &SessionContext,
    checkpoint: CheckpointCommand,
    metadata: ExecutorMetadata,
) -> SparkResult<ExecutePlanResponseStream> {
    let CheckpointCommand {
        relation,
        local: _,
        eager,
        storage_level,
    } = checkpoint;
    if !eager {
        return Err(SparkError::unsupported("lazy DataFrame checkpoint"));
    }
    if storage_level.is_some() {
        return Err(SparkError::unsupported(
            "checkpoint StorageLevel; checkpoints are object-store backed",
        ));
    }
    let relation = relation.required("checkpoint relation")?;
    let query: spec::QueryPlan = relation.try_into()?;
    let relation_id = uuid::Uuid::new_v4().to_string();
    let plan = spec::Plan::Command(spec::CommandPlan::new(
        spec::CommandNode::RemoteCheckpoint {
            relation_id: relation_id.clone(),
            input: Box::new(query),
        },
    ));
    let mode = ExecutorMode::command_with_completion(move |_, _| {
        Ok(Some(ExecutorOutput::new(
            ExecutorBatch::CheckpointCommandResult(Box::new(CheckpointCommandResult {
                relation: Some(CachedRemoteRelation { relation_id }),
            })),
        )))
    });
    handle_execute_plan(ctx, plan, metadata, mode).await
}

pub(crate) async fn handle_execute_remove_cached_remote_relation_command(
    ctx: &SessionContext,
    _command: RemoveCachedRemoteRelationCommand,
    metadata: ExecutorMetadata,
) -> SparkResult<ExecutePlanResponseStream> {
    let spark = ctx.extension::<SparkSession>()?;
    // TODO: Remove checkpoint data on a best-effort basis when the client releases the relation.
    // Checkpoints have session lifetime so plans can safely share their immutable relation ID.
    // The registry and object-store namespace are cleared together after the job runner stops.
    let output = metadata
        .reattachable
        .then(ExecutorOutput::complete)
        .into_iter();
    Ok(ExecutePlanResponseStream::for_session(
        &spark,
        metadata.operation_id,
        Box::pin(stream::iter(output.into_iter().map(Ok))),
    ))
}

/// Interrupts `executors` at once, and returns the operation IDs of those interrupted now. As in
/// Spark, they stay in the session until released, for a reattach to report the interruption.
async fn interrupt(executors: Vec<Arc<Executor>>) -> SparkResult<Vec<String>> {
    let interrupted =
        futures::future::try_join_all(executors.iter().map(|x| x.interrupt())).await?;
    Ok(executors
        .iter()
        .zip(interrupted)
        .filter(|(_, interrupted)| *interrupted)
        .map(|(executor, _)| executor.metadata.operation_id.clone())
        .collect())
}

pub(crate) async fn handle_interrupt_all(ctx: &SessionContext) -> SparkResult<Vec<String>> {
    let spark = ctx.extension::<SparkSession>()?;
    interrupt(spark.executors()?).await
}

pub(crate) async fn handle_interrupt_tag(
    ctx: &SessionContext,
    tag: String,
) -> SparkResult<Vec<String>> {
    let spark = ctx.extension::<SparkSession>()?;
    interrupt(spark.executors_with_tag(tag.as_str())?).await
}

pub(crate) async fn handle_interrupt_operation_id(
    ctx: &SessionContext,
    operation_id: String,
) -> SparkResult<Vec<String>> {
    let spark = ctx.extension::<SparkSession>()?;
    interrupt(
        spark
            .get_executor(operation_id.as_str())?
            .into_iter()
            .collect(),
    )
    .await
}

pub(crate) async fn handle_reattach_execute(
    ctx: &SessionContext,
    operation_id: String,
    response_id: Option<String>,
) -> SparkResult<ExecutePlanResponseStream> {
    let spark = ctx.extension::<SparkSession>()?;
    // Spark's error class tells the client that its ExecutePlan never reached the server, as when
    // it was refused at capacity, so that the client sends it again rather than failing.
    let executor = spark.get_executor(operation_id.as_str())?.ok_or_else(|| {
        SparkError::invalid(format!(
            "[INVALID_HANDLE.OPERATION_NOT_FOUND] The handle {operation_id} is invalid. \
             Operation not found."
        ))
    })?;
    if !executor.metadata.reattachable {
        return Err(SparkError::invalid(format!(
            "[INVALID_CURSOR.NOT_REATTACHABLE] The cursor is invalid. The cursor is not \
             reattachable: {operation_id}"
        )));
    }
    executor.pause_if_running().await?;
    if let Some(response_id) = response_id {
        executor.release(response_id)?;
    }
    let rx = executor.start()?;
    Ok(
        ExecutePlanResponseStream::for_session(&spark, operation_id, rx)
            .with_execution(executor.metadata.execution.upgrade()),
    )
}

pub(crate) async fn handle_release_execute(
    ctx: &SessionContext,
    operation_id: String,
    response_id: Option<String>,
) -> SparkResult<()> {
    let spark = ctx.extension::<SparkSession>()?;
    let executor = spark.get_executor(operation_id.as_str())?;
    // An execution that cannot be reattached leaves with its response stream.
    let Some(executor) = executor.filter(|executor| executor.metadata.reattachable) else {
        return Ok(());
    };
    if let Some(response_id) = response_id {
        executor.release(response_id)?;
    } else if let Some(executor) = spark.remove_executor(operation_id.as_str())? {
        // As in Spark, an execution released before it ended stops.
        executor.interrupt().await?;
    }
    Ok(())
}

#[cfg(test)]
#[expect(clippy::unwrap_used, clippy::panic)]
mod tests {
    use std::sync::Weak;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use datafusion::arrow::array::{Int32Array, RecordBatch};
    use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
    use datafusion::error::DataFusionError;
    use datafusion::execution::SendableRecordBatchStream;
    use datafusion::physical_plan::ExecutionPlan;
    use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
    use datafusion::prelude::{SessionConfig, SessionContext};
    use futures::StreamExt;
    use lakeserve_common_datafusion::session::activity::ActivityTracker;
    use lakeserve_common_datafusion::session::job::JobRunner;
    use lakeserve_common_datafusion::session::topology::{
        Classification, ProcessResources, Topology,
    };
    use tokio::sync::Notify;
    use tokio::time::Instant;

    use super::*;
    use crate::query_events::QueryCounters;
    use crate::session::SparkSessionOptions;

    const OPTIONS: SparkSessionOptions = SparkSessionOptions {
        execution_heartbeat_interval: Duration::from_secs(3600),
        reattach_timeout: Duration::from_secs(60),
    };

    /// Signals once dropped.
    struct Dropped(Arc<Notify>);

    impl Drop for Dropped {
        fn drop(&mut self) {
            self.0.notify_one();
        }
    }

    /// How the test job runner runs a plan.
    #[derive(Clone, Copy)]
    enum Job {
        /// Runs until dropped, without a batch, as a long write does.
        Endless,
        /// Sends a batch every second until dropped.
        Ticking,
        /// Sends a batch every second, three times.
        Three,
        /// Never starts, as a query that waits for its turn.
        Waiting,
    }

    /// Runs every plan as its job says, and tells when what it ran is dropped.
    struct TestRunner {
        job: Job,
        dropped: Arc<Notify>,
        batches: Arc<AtomicUsize>,
    }

    fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]))
    }

    #[tonic::async_trait]
    impl JobRunner for TestRunner {
        async fn execute(
            &self,
            _ctx: &SessionContext,
            _plan: Arc<dyn ExecutionPlan>,
        ) -> datafusion::common::Result<SendableRecordBatchStream> {
            let guard = Dropped(Arc::clone(&self.dropped));
            let batch = RecordBatch::try_new(schema(), vec![Arc::new(Int32Array::from(vec![1]))])?;
            let batches = Arc::clone(&self.batches);
            let count = match self.job {
                Job::Waiting => {
                    let _guard = guard;
                    return futures::future::pending().await;
                }
                Job::Endless => 0,
                Job::Ticking => usize::MAX,
                Job::Three => 3,
            };
            let stream = futures::stream::unfold(0, move |sent| {
                let (batch, batches) = (batch.clone(), Arc::clone(&batches));
                let _ = &guard;
                async move {
                    if matches!(count, 0) {
                        futures::future::pending::<()>().await;
                    }
                    if sent == count {
                        return None;
                    }
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    batches.fetch_add(1, Ordering::Relaxed);
                    Some((Ok(batch), sent + 1))
                }
            });
            Ok(Box::pin(RecordBatchStreamAdapter::new(schema(), stream)))
        }

        fn explain(
            &self,
            _ctx: &SessionContext,
            _plan: Arc<dyn ExecutionPlan>,
        ) -> datafusion::common::Result<Option<String>> {
            Ok(None)
        }

        fn topology(&self) -> Arc<Topology> {
            Arc::new(Topology::local(ProcessResources::with_cores(4), 0))
        }

        fn classify(
            &self,

            _: &Arc<dyn ExecutionPlan>,

            _: &SessionConfig,
        ) -> datafusion::common::Result<Classification> {
            Ok(Classification::local())
        }

        async fn stop(&self) {}
    }

    /// A session whose plans run as `job` says, and what tells when they are dropped and how many
    /// batches they sent.
    fn session(job: Job) -> (SessionContext, Arc<SparkSession>, TestJob) {
        let spark = Arc::new(
            SparkSession::try_new("s".to_string(), "u".to_string(), OPTIONS.clone()).unwrap(),
        );
        let (dropped, batches) = (Arc::new(Notify::new()), Arc::new(AtomicUsize::new(0)));
        let runner = TestRunner {
            job,
            dropped: Arc::clone(&dropped),
            batches: Arc::clone(&batches),
        };
        let config = SessionConfig::new()
            .with_extension(Arc::clone(&spark))
            .with_extension(Arc::new(JobService::new(Box::new(runner))));
        let job = TestJob { dropped, batches };
        (SessionContext::new_with_config(config), spark, job)
    }

    struct TestJob {
        dropped: Arc<Notify>,
        batches: Arc<AtomicUsize>,
    }

    impl TestJob {
        fn batches(&self) -> usize {
            self.batches.load(Ordering::Relaxed)
        }
    }

    /// A command that runs as the session's job says.
    fn command() -> spec::CommandPlan {
        spec::CommandPlan::new(spec::CommandNode::SetVariable {
            variable: "spark.lakeserve.test".to_string(),
            value: "1".to_string(),
        })
    }

    fn metadata(reattachable: bool) -> ExecutorMetadata {
        ExecutorMetadata {
            operation_id: "op".to_string(),
            tags: vec!["tag".to_string()],
            reattachable,
            execution: Weak::new(),
        }
    }

    async fn execute(ctx: &SessionContext, reattachable: bool) -> ExecutePlanResponseStream {
        handle_execute_sql_command_plan(ctx, command(), metadata(reattachable))
            .await
            .unwrap()
    }

    /// An execution counted as a running operation of `tracker`'s session, as the server starts
    /// one, and its metadata.
    fn tracked(
        tracker: &ActivityTracker,
        reattachable: bool,
    ) -> (Arc<Execution>, ExecutorMetadata) {
        let execution = Arc::new(
            Execution::new(
                "s".to_string(),
                "op".to_string(),
                Box::new(()),
                Arc::new(QueryCounters::default()),
            )
            .with_operation(Some(tracker.begin_operation())),
        );
        let metadata = ExecutorMetadata {
            execution: Arc::downgrade(&execution),
            ..metadata(reattachable)
        };
        (execution, metadata)
    }

    /// The operations of `tracker`'s session that run once the tasks that ended have dropped
    /// what they held.
    async fn running(tracker: &ActivityTracker) -> usize {
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        tracker.running_operations()
    }

    #[tokio::test(start_paused = true)]
    async fn an_execution_counts_as_running_until_it_ends_however_it_ends() {
        let tracker = ActivityTracker::new();
        // It completes, and its client reads its responses to the end.
        let (ctx, _, _job) = session(Job::Three);
        let (execution, metadata) = tracked(&tracker, false);
        let mut responses = handle_execute_sql_command_plan(&ctx, command(), metadata)
            .await
            .unwrap()
            .with_execution(Some(execution));
        assert_eq!(running(&tracker).await, 1);
        while let Some(response) = responses.next().await {
            response.unwrap();
        }
        drop(responses);
        assert_eq!(running(&tracker).await, 0);
        // It is cancelled.
        let (ctx, _, job) = session(Job::Endless);
        let (execution, metadata) = tracked(&tracker, true);
        let mut responses = handle_execute_sql_command_plan(&ctx, command(), metadata)
            .await
            .unwrap()
            .with_execution(Some(execution));
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert_eq!(running(&tracker).await, 1);
        handle_interrupt_operation_id(&ctx, "op".to_string())
            .await
            .unwrap();
        job.dropped.notified().await;
        while responses.next().await.is_some() {}
        drop(responses);
        assert_eq!(running(&tracker).await, 0);
        // Its client goes away, and it cannot be reattached.
        let (ctx, _, job) = session(Job::Endless);
        let (execution, metadata) = tracked(&tracker, false);
        let responses = handle_execute_sql_command_plan(&ctx, command(), metadata)
            .await
            .unwrap()
            .with_execution(Some(execution));
        drop(responses);
        job.dropped.notified().await;
        assert_eq!(running(&tracker).await, 0);
        // It fails.
        let (execution, metadata) = tracked(&tracker, false);
        let failing = futures::stream::iter([Err::<RecordBatch, _>(DataFusionError::Execution(
            "boom".to_string(),
        ))]);
        let executor = Executor::new(
            metadata,
            Box::pin(RecordBatchStreamAdapter::new(schema(), failing)),
            &OPTIONS,
            ExecutorMode::Query,
        );
        let mut responses = ExecutePlanResponseStream::new(
            "s".to_string(),
            "op".to_string(),
            executor.start().unwrap(),
        )
        .with_execution(Some(execution));
        let mut failed = false;
        while let Some(response) = responses.next().await {
            failed |= response.is_err();
        }
        assert!(failed);
        drop(responses);
        assert_eq!(running(&tracker).await, 0);
        // It fails before it runs, as a plan that does not plan does.
        let (execution, _) = tracked(&tracker, false);
        drop(execution);
        assert_eq!(tracker.running_operations(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn an_interrupted_command_stops_and_its_client_is_told() {
        for interrupt in ["all", "tag", "operation"] {
            let (ctx, _, job) = session(Job::Endless);
            let mut responses = execute(&ctx, true).await;
            let interrupted = match interrupt {
                "all" => handle_interrupt_all(&ctx).await,
                "tag" => handle_interrupt_tag(&ctx, "tag".to_string()).await,
                _ => handle_interrupt_operation_id(&ctx, "op".to_string()).await,
            };
            assert_eq!(interrupted.unwrap(), vec!["op".to_string()], "{interrupt}");
            // The command is gone before the interrupt returns.
            tokio::time::timeout(Duration::ZERO, job.dropped.notified())
                .await
                .unwrap();
            let error = responses.next().await.unwrap().unwrap_err();
            assert!(error.message().contains("OPERATION_CANCELED"), "{error}");
            assert!(responses.next().await.is_none());
            // A client that reattaches is told so too. Were the operation unknown, a client that
            // had no response yet would send the command again.
            let error = handle_reattach_execute(&ctx, "op".to_string(), None)
                .await
                .err()
                .unwrap();
            assert!(error.to_string().contains("OPERATION_CANCELED"), "{error}");
            assert!(handle_interrupt_all(&ctx).await.unwrap().is_empty());
            handle_release_execute(&ctx, "op".to_string(), None)
                .await
                .unwrap();
        }
    }

    #[tokio::test(start_paused = true)]
    async fn an_execution_is_interrupted_while_it_waits_to_run() {
        let (ctx, spark, job) = session(Job::Waiting);
        let waiting = tokio::spawn({
            let ctx = ctx.clone();
            async move { handle_execute_sql_command_plan(&ctx, command(), metadata(true)).await }
        });
        for _ in 0..100 {
            if spark.get_executor("op").unwrap().is_some() {
                break;
            }
            tokio::task::yield_now().await;
        }
        let interrupted = handle_interrupt_operation_id(&ctx, "op".to_string()).await;
        assert_eq!(interrupted.unwrap(), vec!["op".to_string()]);
        let error = waiting.await.unwrap().err().unwrap();
        assert!(error.to_string().contains("OPERATION_CANCELED"), "{error}");
        tokio::time::timeout(Duration::ZERO, job.dropped.notified())
            .await
            .unwrap();
        assert!(spark.get_executor("op").unwrap().is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn a_command_stops_once_a_client_that_cannot_reattach_leaves() {
        let (ctx, spark, job) = session(Job::Endless);
        let responses = execute(&ctx, false).await;
        drop(responses);
        // Without waiting for a heartbeat to fail to send.
        tokio::time::timeout(Duration::from_secs(1), job.dropped.notified())
            .await
            .unwrap();
        // Spark releases such an execution with its response stream.
        assert!(spark.get_executor("op").unwrap().is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn a_command_runs_on_without_its_client_until_the_reattach_timeout() {
        let (ctx, _, job) = session(Job::Ticking);
        let responses = execute(&ctx, true).await;
        tokio::time::sleep(Duration::from_secs(3)).await;
        let left = Instant::now();
        drop(responses);
        let before = job.batches();
        let timeout = OPTIONS.reattach_timeout + Duration::from_secs(2);
        tokio::time::timeout(timeout, job.dropped.notified())
            .await
            .unwrap();
        assert!(left.elapsed() >= OPTIONS.reattach_timeout);
        // It ran on meanwhile.
        assert!(job.batches() >= before + 50, "{before} {}", job.batches());
        let error = handle_reattach_execute(&ctx, "op".to_string(), None)
            .await
            .err()
            .unwrap();
        assert!(error.to_string().contains("OPERATION_ABANDONED"), "{error}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_command_that_ended_without_its_client_gives_its_result_to_a_reattach() {
        let (ctx, _, job) = session(Job::Three);
        let mut responses = execute(&ctx, true).await;
        tokio::time::sleep(Duration::from_millis(1500)).await;
        drop(responses);
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert_eq!(job.batches(), 3);
        responses = handle_reattach_execute(&ctx, "op".to_string(), None)
            .await
            .unwrap();
        let mut types = vec![];
        while let Some(response) = responses.next().await {
            types.push(response.unwrap().response_type);
        }
        let [
            Some(ResponseType::SqlCommandResult(result)),
            Some(ResponseType::ResultComplete(_)),
        ] = types.as_slice()
        else {
            panic!("expected the result and its end: {types:?}");
        };
        assert!(result.relation.is_some());
    }

    #[tokio::test(start_paused = true)]
    async fn a_reattached_execution_keeps_its_place_and_is_counted_once() {
        let options = SparkSessionOptions {
            execution_heartbeat_interval: Duration::from_secs(3600),
            reattach_timeout: Duration::from_secs(60),
        };
        let spark = Arc::new(
            SparkSession::try_new("s".to_string(), "u".to_string(), options.clone()).unwrap(),
        );
        let ctx = SessionContext::new_with_config(
            SessionConfig::new().with_extension(Arc::clone(&spark)),
        );
        // What admitted the execution: held while the execution lasts.
        let admitted = Arc::new(());
        let counters = Arc::new(QueryCounters::default());
        let execution = Arc::new(Execution::new(
            "s".to_string(),
            "op".to_string(),
            Box::new(Arc::clone(&admitted)),
            Arc::clone(&counters),
        ));
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int32Array::from(vec![1]))],
        )
        .unwrap();
        let batches = futures::stream::iter((0..4).map(move |_| Ok(batch.clone())));
        let metadata = ExecutorMetadata {
            operation_id: "op".to_string(),
            tags: vec![],
            reattachable: true,
            execution: Arc::downgrade(&execution),
        };
        let executor = Executor::new(
            metadata,
            Box::pin(RecordBatchStreamAdapter::new(schema, batches)),
            &options,
            ExecutorMode::Query,
        );
        let mut first = ExecutePlanResponseStream::new(
            "s".to_string(),
            "op".to_string(),
            executor.start().unwrap(),
        )
        .with_execution(Some(execution));
        spark.add_executor(executor).unwrap();
        first.next().await.unwrap().unwrap();
        // The client goes away; the execution keeps its place while it may come back.
        drop(first);
        assert_eq!(Arc::strong_count(&admitted), 2);
        let mut second = handle_reattach_execute(&ctx, "op".to_string(), None)
            .await
            .unwrap();
        while let Some(response) = second.next().await {
            response.unwrap();
        }
        drop(second);
        let counted = counters.snapshot();
        assert_eq!((counted.finished, counted.cancelled), (1, 0));
        assert_eq!(Arc::strong_count(&admitted), 1);
    }
}
