use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use async_stream;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::prelude::SessionContext;
use futures::stream::BoxStream;
use lakeserve_common::stack::{Grown, grow};
use lakeserve_common::storage_credentials::redact_storage_options;
use lakeserve_common::unsupported::{self, UserCodeKind};
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;
use lakeserve_common_datafusion::session::activity::{ActivityTracker, RunningOperation};
use lakeserve_iceberg::file_counts::FileCounts;
use lakeserve_maintenance_service::MaintenanceService;
use lakeserve_memory::{Tracked, Work};
use lakeserve_session::error::SessionResult;
use lakeserve_session::session_manager::SessionManager;
use log::{Level, debug, log_enabled};
use prost::Message;
use tokio::time::Instant;
use tokio_util::task::TaskTracker;
use tonic::codegen::tokio_stream::StreamExt;
use tonic::{Request, Response, Status, Streaming};
use uuid::Uuid;

use crate::entrypoint::AdmissionControl;
use crate::error::{ProtoFieldExt, SparkError, SparkResult};
use crate::executor::ExecutorMetadata;
use crate::grpc::codec::room_for_messages;
use crate::maintenance::ServerSessions;
use crate::proto::expression::udf_kind;
use crate::query_events::{Execution, QueryCounters};
use crate::service;
use crate::service::{ExecutePlanResponseStream, SqlText};
use crate::session::SparkSession;
use crate::spark::connect::analyze_plan_request::Analyze;
use crate::spark::connect::interrupt_request::{Interrupt, InterruptType};
use crate::spark::connect::release_execute_request::{Release, ReleaseAll, ReleaseUntil};
use crate::spark::connect::spark_connect_service_server::SparkConnectService;
use crate::spark::connect::{
    AddArtifactsRequest, AddArtifactsResponse, AnalyzePlanRequest, AnalyzePlanResponse,
    ArtifactStatusesRequest, ArtifactStatusesResponse, CloneSessionRequest, CloneSessionResponse,
    Command, ConfigRequest, ConfigResponse, ExecutePlanRequest, ExecutePlanResponse,
    FetchErrorDetailsRequest, FetchErrorDetailsResponse, GetStatusRequest, GetStatusResponse,
    InterruptRequest, InterruptResponse, Plan, ReattachExecuteRequest, ReleaseExecuteRequest,
    ReleaseExecuteResponse, ReleaseSessionRequest, ReleaseSessionResponse, config_request, plan,
};

/// Per-request CPU-slot identity carried from parsing through planning and execution.
pub type PlanningWork = Arc<Work>;

pub struct SparkConnectServer {
    pub(crate) ingest_session: ServerSessions,
    session_manager: SessionManager,
    admission: AdmissionControl,
    queries: Arc<QueryCounters>,
    /// The executions that cannot be reattached, each tracked until it ends, so that a stopping
    /// server lets them finish within its grace period whatever endpoint started them.
    executions: TaskTracker,
    /// The per-partition file counts of the Iceberg tables the server has looked at, which table
    /// maintenance keeps and inserts are pushed back with.
    file_counts: Arc<FileCounts>,
    /// Table maintenance, once the server has started it.
    maintenance: OnceLock<Arc<MaintenanceService>>,
    /// Count of large-request planning scopes gated under CPU slots on this server.
    large_plans: AtomicU64,
}

impl SparkConnectServer {
    pub fn new(
        session_manager: SessionManager,
        admission: AdmissionControl,
        queries: Arc<QueryCounters>,
    ) -> Self {
        Self {
            ingest_session: ServerSessions::for_user(
                session_manager.server_owned(),
                "lakeserve-ingest",
            ),
            session_manager,
            admission,
            queries,
            executions: TaskTracker::new(),
            file_counts: Arc::default(),
            maintenance: OnceLock::new(),
            large_plans: AtomicU64::new(0),
        }
    }

    /// The per-partition file counts of the server's Iceberg tables.
    pub fn file_counts(&self) -> &Arc<FileCounts> {
        &self.file_counts
    }

    /// Creates a per-request CPU-slot identity when a request is large enough to be gated during
    /// parsing and planning.
    pub fn planning_work(&self, bytes: usize) -> Option<Arc<Work>> {
        (bytes >= crate::insert::SMALL_WORK).then(Work::new)
    }

    /// Runs large request planning under the server's CPU slots with an identity of its own,
    /// unless the caller already runs under one.
    pub async fn plan_request<F: Future>(&self, bytes: usize, plan: F) -> F::Output {
        self.plan_work(bytes, None, plan).await
    }

    /// Number of large-request planning scopes gated under CPU slots on this server.
    pub fn large_plans(&self) -> u64 {
        self.large_plans.load(Ordering::Relaxed)
    }

    /// Runs large request planning under `work` (or a fresh identity if `None`), unless `bytes` is
    /// small or the caller already runs under a query identity.
    pub async fn plan_work<F: Future>(
        &self,
        bytes: usize,
        work: Option<&Arc<Work>>,
        plan: F,
    ) -> F::Output {
        // A plan that the request carries may nest deeply, and is dropped wherever the request ends.
        let plan = Grown::new(plan);
        if bytes < crate::insert::SMALL_WORK || lakeserve_memory::current().is_some() {
            plan.await
        } else {
            self.large_plans.fetch_add(1, Ordering::Relaxed);
            let query = work.map_or_else(|| Work::new().query(), Work::query);
            Tracked::gated(plan, query).await
        }
    }

    /// Table maintenance, if the server runs it.
    pub fn maintenance(&self) -> Option<&Arc<MaintenanceService>> {
        self.maintenance.get()
    }

    /// Makes the server's table maintenance known. Only the first call has an effect.
    pub(crate) fn set_maintenance(&self, maintenance: Arc<MaintenanceService>) {
        let _ = self.maintenance.set(maintenance);
    }

    /// The executions that cannot be reattached and have not ended.
    pub(crate) fn executions(&self) -> &TaskTracker {
        &self.executions
    }

    /// Runs the SQL statement `sql` in a session as one execution, which cannot be reattached: a
    /// query sends its rows, and a command its result as a local relation.
    /// It waits for a place until `deadline` at the latest.
    pub(crate) async fn execute_sql(
        &self,
        session_id: String,
        user_id: String,
        sql: String,
        deadline: Option<Instant>,
    ) -> SparkResult<ExecutePlanResponseStream> {
        let bytes = sql.len();
        let sql = SqlText::Spark(sql);
        self.execute_sql_with_work(session_id, user_id, sql, deadline, bytes, None)
            .await
    }

    /// Runs the SQL statement `sql` in a session, carrying `work` and `planning_bytes` into
    /// planning without double-wrapping the planning gate.
    pub(crate) async fn execute_sql_with_work(
        &self,
        session_id: String,
        user_id: String,
        sql: SqlText,
        deadline: Option<Instant>,
        planning_bytes: usize,
        work: Option<&Arc<Work>>,
    ) -> SparkResult<ExecutePlanResponseStream> {
        let (ctx, metadata, execution) = self
            .start_execution(
                self.session_manager
                    .get_or_create_session_context(session_id, user_id),
                None,
                vec![],
                false,
                deadline,
                None,
            )
            .await?;
        let planning_bytes = planning_bytes.max(sql.len());
        let stream = self
            .plan_work(
                planning_bytes,
                work,
                Box::pin(service::handle_execute_sql(&ctx, sql, metadata)),
            )
            .await?;
        Ok(stream.with_execution(Some(execution)))
    }

    /// Runs the SQL statement `sql`, which another dialect was translated to, in a session as one
    /// execution, for an endpoint in this process: a query streams its rows, and a command runs to its end
    /// before its result arrives as a local relation. Dropping the stream interrupts the
    /// execution.
    pub async fn execute_sql_responses(
        &self,
        session_id: String,
        user_id: String,
        sql: String,
        deadline: Option<Instant>,
    ) -> Result<BoxStream<'static, Result<ExecutePlanResponse, Status>>, Status> {
        let bytes = sql.len();
        self.execute_sql_responses_with_work(session_id, user_id, sql, deadline, bytes, None)
            .await
    }

    /// Like [`Self::execute_sql_responses`], carrying a caller's per-request planning identity and
    /// request byte count into planning.
    pub async fn execute_sql_responses_with_work(
        &self,
        session_id: String,
        user_id: String,
        sql: String,
        deadline: Option<Instant>,
        planning_bytes: usize,
        work: Option<&Arc<Work>>,
    ) -> Result<BoxStream<'static, Result<ExecutePlanResponse, Status>>, Status> {
        let stream = self
            .execute_sql_with_work(
                session_id,
                user_id,
                SqlText::Translated(sql),
                deadline,
                planning_bytes,
                work,
            )
            .await?;
        Ok(Box::pin(stream))
    }

    /// The Arrow schema of the rows that the SQL statement `sql` returns in a session if it is a
    /// query, which is resolved and analyzed but not run; `None` if it is a command.
    pub async fn describe_sql(
        &self,
        session_id: String,
        user_id: String,
        sql: String,
    ) -> Result<Option<SchemaRef>, Status> {
        let ctx = self
            .session_manager
            .get_or_create_session_context(session_id, user_id)
            .await
            .map_err(SparkError::from)?;
        Ok(self
            .plan_request(sql.len(), Box::pin(service::analyze_sql_schema(&ctx, sql)))
            .await?)
    }

    /// The sessions of the server, which endpoints in this process share.
    pub fn session_manager(&self) -> &SessionManager {
        &self.session_manager
    }

    /// Sets the time zone of the session of `ctx`, as `SET TIME ZONE` does, but without an
    /// execution: an endpoint in this process keeps its sessions' zone in step with its own,
    /// which needs no place among the executions, and changes the session at once or not at all.
    pub fn set_session_time_zone(ctx: &SessionContext, time_zone: &str) -> Result<(), Status> {
        Ok(service::set_session_time_zone(ctx, time_zone)?)
    }

    /// Sets the setting `key` of the session of `ctx` to `value`, as Spark's `SET key=value`
    /// does, but without an execution: for an endpoint in this process that takes settings as a
    /// client connects, which needs no place among the executions.
    pub async fn set_session_config(
        ctx: &SessionContext,
        key: &str,
        value: &str,
    ) -> Result<(), Status> {
        let pair = crate::spark::connect::KeyValue {
            key: key.to_string(),
            value: Some(value.to_string()),
        };
        service::handle_config_set(ctx, vec![pair]).await?;
        Ok(())
    }

    /// Counts a statement of an endpoint in this process as running until the returned token is
    /// dropped, as an execution is, so that a stopping server lets it finish within its grace
    /// period even if it runs no execution, as a statement of the endpoint's own does.
    pub fn track_statement(&self) -> tokio_util::task::task_tracker::TaskTrackerToken {
        self.executions.token()
    }

    /// Yield an execution place only when an upload actually has to wait.
    /// Keep the session and shutdown tracking alive throughout the upload.
    pub(crate) async fn receive<T, E: From<datafusion::common::DataFusionError>>(
        &self,
        execution: &Execution,
        receive: impl Future<Output = Result<T, E>>,
    ) -> Result<T, E> {
        let mut receive = std::pin::pin!(receive);
        if let std::task::Poll::Ready(result) = futures::poll!(&mut receive) {
            return result;
        }
        execution.release_admission();
        let data = receive.await?;
        execution.resume_admission((self.admission)(None).await?);
        Ok(data)
    }

    /// Admits an execution in a session, and gets the session's context. Admission comes first, so
    /// that a server at capacity refuses a request before it plans it; the execution keeps its
    /// place until its responses are sent. It waits for a place until `deadline` at the latest.
    pub(crate) async fn start_execution(
        &self,
        session: impl Future<Output = SessionResult<SessionContext>>,
        operation_id: Option<String>,
        tags: Vec<String>,
        reattachable: bool,
        deadline: Option<Instant>,
        observed_server_side_session_id: Option<String>,
    ) -> SparkResult<(SessionContext, ExecutorMetadata, Arc<Execution>)> {
        let admitted = (self.admission)(deadline).await?;
        // An execution that cannot be reattached ends with its client's request, which a
        // stopping server waits for; one that can be reattached may run on without a request,
        // and is interrupted once the other executions have ended.
        let token = (!reattachable).then(|| self.executions.token());
        let operation_id = operation_id.unwrap_or_else(|| Uuid::new_v4().to_string());
        let ctx = session.await?;
        let spark = checked_session(&ctx, observed_server_side_session_id.as_deref())?;
        // The session counts the execution as running from here to the end of its last response
        // stream, so that neither its idle timeout nor a new session closes it meanwhile.
        let operation = running_operation(&ctx);
        let mut execution = Execution::new(
            spark.session_id().to_string(),
            operation_id.clone(),
            admitted,
            Arc::clone(&self.queries),
        )
        .with_operation(operation);
        if let Some(token) = token {
            execution = execution.with_token(token);
        }
        let execution = Arc::new(execution);
        let metadata = ExecutorMetadata {
            operation_id,
            tags,
            reattachable,
            execution: Arc::downgrade(&execution),
        };
        Ok((ctx, metadata, execution))
    }
}

/// The deadline a gRPC request's `grpc-timeout` header sets, as gRPC's protocol writes it: at
/// most 8 digits and a unit, `H`, `M`, `S`, `m`, `u` or `n`.
fn grpc_timeout(metadata: &tonic::metadata::MetadataMap) -> Option<Duration> {
    let value = metadata.get("grpc-timeout")?.to_str().ok()?;
    let (digits, unit) = value.split_at(value.len().checked_sub(1)?);
    if digits.is_empty() || digits.len() > 8 {
        return None;
    }
    let n: u64 = digits.parse().ok()?;
    Some(match unit {
        "H" => Duration::from_secs(n.checked_mul(3600)?),
        "M" => Duration::from_secs(n.checked_mul(60)?),
        "S" => Duration::from_secs(n),
        "m" => Duration::from_millis(n),
        "u" => Duration::from_micros(n),
        "n" => Duration::from_nanos(n),
        _ => return None,
    })
}

fn is_reattachable(
    request_options: &[crate::spark::connect::execute_plan_request::RequestOption],
) -> bool {
    use crate::spark::connect::execute_plan_request::request_option::RequestOption;

    for item in request_options {
        if let Some(RequestOption::ReattachOptions(v)) = &item.request_option {
            return v.reattachable;
        }
    }
    false
}

/// Utility function to handle execution of a command by routing it to the appropriate handler.
/// Still has some CommandTypes that are not implemented.
async fn handle_command(
    ctx: &SessionContext,
    command: crate::spark::connect::command::CommandType,
    metadata: ExecutorMetadata,
) -> SparkResult<ExecutePlanResponseStream> {
    use crate::spark::connect::command::CommandType;

    match command {
        CommandType::RegisterFunction(udf) => Err(unsupported::user_code(udf_kind(&udf)).into()),
        CommandType::WriteOperation(write) => {
            service::handle_execute_write_operation(ctx, write, metadata).await
        }
        CommandType::CreateDataframeView(view) => {
            service::handle_execute_create_dataframe_view(ctx, view, metadata).await
        }
        CommandType::WriteOperationV2(write) => {
            service::handle_execute_write_operation_v2(ctx, write, metadata).await
        }
        CommandType::SqlCommand(sql) => {
            service::handle_execute_sql_command(ctx, sql, metadata).await
        }
        CommandType::WriteStreamOperationStart(_)
        | CommandType::StreamingQueryCommand(_)
        | CommandType::StreamingQueryManagerCommand(_)
        | CommandType::StreamingQueryListenerBusCommand(_) => {
            Err(unsupported::structured_streaming().into())
        }
        CommandType::GetResourcesCommand(resource) => {
            service::handle_execute_get_resources_command(ctx, resource, metadata).await
        }
        CommandType::RegisterTableFunction(_) => {
            Err(unsupported::user_code(UserCodeKind::PythonTableFunction).into())
        }
        CommandType::RegisterDataSource(_) => {
            Err(unsupported::user_code(UserCodeKind::PythonDataSource).into())
        }
        CommandType::CreateResourceProfileCommand(_) => {
            Err(SparkError::todo("create resource profile command"))
        }
        CommandType::CheckpointCommand(checkpoint) => {
            service::handle_execute_checkpoint_command(ctx, checkpoint, metadata).await
        }
        CommandType::RemoveCachedRemoteRelationCommand(command) => {
            service::handle_execute_remove_cached_remote_relation_command(ctx, command, metadata)
                .await
        }
        CommandType::MergeIntoTableCommand(command) => {
            service::handle_execute_merge_into_table_command(ctx, command, metadata).await
        }
        CommandType::MlCommand(_) => Err(SparkError::todo("ml command")),
        CommandType::ExecuteExternalCommand(_) => Err(SparkError::todo("execute external command")),
        CommandType::PipelineCommand(_) => Err(SparkError::todo("pipeline command")),
        CommandType::Extension(_) => Err(SparkError::todo("command extension")),
    }
}

/// Logs `value`, a request or response, at debug level, with the values of storage options,
/// such as the credentials of `CREATE TEMPORARY VIEW ... USING iceberg OPTIONS (...)`, redacted.
pub(crate) fn debug_redacted(value: &impl std::fmt::Debug) {
    if log_enabled!(Level::Debug) {
        // It may be a message that nests as deeply as any that is decoded.
        let text = room_for_messages().run(|| format!("{value:?}"));
        debug!("{}", redact_storage_options(&text));
    }
}

/// The Spark session of `ctx`, if the client saw no other server-side session; see
/// [`SparkSession::check_observed_server_side_session_id`].
/// Counts a request as a running operation of its session while it is served, so that neither
/// the session's idle timeout nor a new session closes it meanwhile.
fn running_operation(ctx: &SessionContext) -> Option<RunningOperation> {
    ctx.extension::<ActivityTracker>()
        .ok()
        .map(|tracker| tracker.begin_operation())
}

fn checked_session(ctx: &SessionContext, observed: Option<&str>) -> SparkResult<Arc<SparkSession>> {
    let spark = ctx.extension::<SparkSession>()?;
    spark.check_observed_server_side_session_id(observed)?;
    Ok(spark)
}

#[tonic::async_trait]
impl SparkConnectService for SparkConnectServer {
    type ExecutePlanStream = ExecutePlanResponseStream;

    async fn execute_plan(
        &self,
        request: Request<ExecutePlanRequest>,
    ) -> Result<Response<Self::ExecutePlanStream>, Status> {
        self.plan_request(grow(|| request.get_ref().encoded_len()), async {
            let timeout = grpc_timeout(request.metadata());
            let request = request.into_inner();
            debug_redacted(&request);
            let reattachable = is_reattachable(&request.request_options);
            // A client that may reattach sets a deadline for each stream of responses, not for the
            // execution, which goes on when a stream ends (Spark's `RpcDeadlines`): only a request
            // that cannot be reattached waits for a place no longer than its deadline.
            let deadline = timeout
                .filter(|_| !reattachable)
                .map(|timeout| Instant::now() + timeout);
            let (ctx, metadata, execution) = self
                .start_execution(
                    self.session_manager.get_or_create_session_context(
                        request.session_id,
                        request.user_context.map(|u| u.user_id).unwrap_or_default(),
                    ),
                    request.operation_id,
                    request.tags,
                    reattachable,
                    deadline,
                    request.client_observed_server_side_session_id,
                )
                .await?;
            let Plan { op_type: op } = request.plan.required("plan")?;
            let op = op.required("plan op")?;
            let stream = match op {
                plan::OpType::Root(relation) => {
                    service::handle_execute_relation(&ctx, relation, metadata).await?
                }
                plan::OpType::Command(Command {
                    command_type: command,
                }) => {
                    let command = command.required("command")?;
                    handle_command(&ctx, command, metadata).await?
                }
                plan::OpType::CompressedOperation(_) => {
                    return Err(Status::unimplemented("compressed operation plan"));
                }
            };
            Ok(Response::new(stream.with_execution(Some(execution))))
        })
        .await
    }

    async fn analyze_plan(
        &self,
        request: Request<AnalyzePlanRequest>,
    ) -> Result<Response<AnalyzePlanResponse>, Status> {
        use crate::spark::connect::analyze_plan_response;

        self.plan_request(grow(|| request.get_ref().encoded_len()), async {
            let request = request.into_inner();
            debug_redacted(&request);
            let session_id = request.session_id.clone();
            let user_id = request.user_context.map(|u| u.user_id).unwrap_or_default();
            let ctx = self
                .session_manager
                .get_or_create_session_context(session_id, user_id)
                .await
                .map_err(SparkError::from)?;
            let spark = checked_session(
                &ctx,
                request.client_observed_server_side_session_id.as_deref(),
            )?;
            let _operation = running_operation(&ctx);
            let analyze = request.analyze.required("analyze")?;
            let result = match analyze {
                Analyze::Schema(schema) => {
                    let schema = service::handle_analyze_schema(&ctx, schema).await?;
                    Some(analyze_plan_response::Result::Schema(schema))
                }
                Analyze::Explain(explain) => {
                    let explain = service::handle_analyze_explain(&ctx, explain).await?;
                    Some(analyze_plan_response::Result::Explain(explain))
                }
                Analyze::TreeString(tree) => {
                    let tree = service::handle_analyze_tree_string(&ctx, tree).await?;
                    Some(analyze_plan_response::Result::TreeString(tree))
                }
                Analyze::IsLocal(local) => {
                    let local = service::handle_analyze_is_local(&ctx, local).await?;
                    Some(analyze_plan_response::Result::IsLocal(local))
                }
                Analyze::IsStreaming(streaming) => {
                    let streaming = service::handle_analyze_is_streaming(&ctx, streaming).await?;
                    Some(analyze_plan_response::Result::IsStreaming(streaming))
                }
                Analyze::InputFiles(input) => {
                    let input = service::handle_analyze_input_files(&ctx, input).await?;
                    Some(analyze_plan_response::Result::InputFiles(input))
                }
                Analyze::SparkVersion(version) => {
                    let version = service::handle_analyze_spark_version(&ctx, version).await?;
                    Some(analyze_plan_response::Result::SparkVersion(version))
                }
                Analyze::DdlParse(ddl) => {
                    let ddl = service::handle_analyze_ddl_parse(&ctx, ddl).await?;
                    Some(analyze_plan_response::Result::DdlParse(ddl))
                }
                Analyze::SameSemantics(same) => {
                    let same = service::handle_analyze_same_semantics(&ctx, same).await?;
                    Some(analyze_plan_response::Result::SameSemantics(same))
                }
                Analyze::SemanticHash(hash) => {
                    let hash = service::handle_analyze_semantic_hash(&ctx, hash).await?;
                    Some(analyze_plan_response::Result::SemanticHash(hash))
                }
                Analyze::Persist(persist) => {
                    let persist = service::handle_analyze_persist(&ctx, persist).await?;
                    Some(analyze_plan_response::Result::Persist(persist))
                }
                Analyze::Unpersist(unpersist) => {
                    let unpersist = service::handle_analyze_unpersist(&ctx, unpersist).await?;
                    Some(analyze_plan_response::Result::Unpersist(unpersist))
                }
                Analyze::GetStorageLevel(level) => {
                    let level = service::handle_analyze_get_storage_level(&ctx, level).await?;
                    Some(analyze_plan_response::Result::GetStorageLevel(level))
                }
                Analyze::JsonToDdl(json) => {
                    let json = service::handle_analyze_json_to_ddl(&ctx, json).await?;
                    Some(analyze_plan_response::Result::JsonToDdl(json))
                }
            };
            let response = AnalyzePlanResponse {
                session_id: request.session_id.clone(),
                server_side_session_id: spark.server_side_session_id().to_string(),
                result,
            };
            debug_redacted(&response);
            Ok(Response::new(response))
        })
        .await
    }

    async fn config(
        &self,
        request: Request<ConfigRequest>,
    ) -> Result<Response<ConfigResponse>, Status> {
        use crate::spark::connect::config_request::operation::OpType;

        let request = request.into_inner();
        debug_redacted(&request);
        let session_id = request.session_id.clone();
        let user_id = request.user_context.map(|u| u.user_id).unwrap_or_default();
        let ctx = self
            .session_manager
            .get_or_create_session_context(session_id, user_id)
            .await
            .map_err(SparkError::from)?;
        checked_session(
            &ctx,
            request.client_observed_server_side_session_id.as_deref(),
        )?;
        let _operation = running_operation(&ctx);
        let config_request::Operation { op_type: op } = request.operation.required("operation")?;
        let op = op.required("operation type")?;
        let response = match op {
            OpType::Get(config_request::Get { keys }) => service::handle_config_get(&ctx, keys)?,
            OpType::Set(config_request::Set { pairs, silent }) => {
                if silent.unwrap_or(false) {
                    service::handle_config_set_silently(&ctx, pairs).await?
                } else {
                    service::handle_config_set(&ctx, pairs).await?
                }
            }
            OpType::GetWithDefault(config_request::GetWithDefault { pairs }) => {
                service::handle_config_get_with_default(&ctx, pairs)?
            }
            OpType::GetOption(config_request::GetOption { keys }) => {
                service::handle_config_get_option(&ctx, keys)?
            }
            OpType::GetAll(config_request::GetAll { prefix }) => {
                service::handle_config_get_all(&ctx, prefix)?
            }
            OpType::Unset(config_request::Unset { keys }) => {
                service::handle_config_unset(&ctx, keys).await?
            }
            OpType::IsModifiable(config_request::IsModifiable { keys }) => {
                service::handle_config_is_modifiable(&ctx, keys)?
            }
        };
        debug_redacted(&response);
        Ok(Response::new(response))
    }

    async fn add_artifacts(
        &self,
        request: Request<Streaming<AddArtifactsRequest>>,
    ) -> Result<Response<AddArtifactsResponse>, Status> {
        let mut request = request.into_inner();
        let first = match request.next().await {
            Some(item) => item?,
            None => {
                return Err(Status::invalid_argument(
                    "at least one artifact request is required",
                ));
            }
        };
        debug_redacted(&first);
        let session_id = first.session_id.clone();
        let user_id = first.user_context.map(|u| u.user_id).unwrap_or_default();
        let ctx = self
            .session_manager
            .get_or_create_session_context(session_id.clone(), user_id)
            .await
            .map_err(SparkError::from)?;
        let spark = checked_session(
            &ctx,
            first.client_observed_server_side_session_id.as_deref(),
        )?;
        let _operation = running_operation(&ctx);
        let payload = first.payload;
        let stream = async_stream::try_stream! {
            if let Some(payload) = payload {
                yield payload;
            }
            while let Some(item) = request.next().await {
                let item = item?;
                debug_redacted(&item);
                if item.session_id != session_id {
                    Err(Status::invalid_argument("session ID must be consistent"))?;
                }
                if let Some(payload) = item.payload {
                    yield payload;
                }
            }
        };
        let artifacts = service::handle_add_artifacts(&ctx, stream).await?;
        let response = AddArtifactsResponse {
            session_id: first.session_id.clone(),
            server_side_session_id: spark.server_side_session_id().to_string(),
            artifacts,
        };
        debug_redacted(&response);
        Ok(Response::new(response))
    }

    async fn artifact_status(
        &self,
        request: Request<ArtifactStatusesRequest>,
    ) -> Result<Response<ArtifactStatusesResponse>, Status> {
        let request = request.into_inner();
        debug_redacted(&request);
        let session_id = request.session_id.clone();
        let user_id = request.user_context.map(|u| u.user_id).unwrap_or_default();
        let ctx = self
            .session_manager
            .get_or_create_session_context(session_id, user_id)
            .await
            .map_err(SparkError::from)?;
        let spark = checked_session(
            &ctx,
            request.client_observed_server_side_session_id.as_deref(),
        )?;
        let statuses = service::handle_artifact_statuses(&ctx, request.names).await?;
        let response = ArtifactStatusesResponse {
            session_id: request.session_id.clone(),
            server_side_session_id: spark.server_side_session_id().to_string(),
            statuses,
        };
        debug_redacted(&response);
        Ok(Response::new(response))
    }

    async fn interrupt(
        &self,
        request: Request<InterruptRequest>,
    ) -> Result<Response<InterruptResponse>, Status> {
        let request = request.into_inner();
        debug_redacted(&request);
        let session_id = request.session_id.clone();
        let user_id = request.user_context.map(|u| u.user_id).unwrap_or_default();
        let ctx = self
            .session_manager
            .get_or_create_session_context(session_id, user_id)
            .await
            .map_err(SparkError::from)?;
        let spark = checked_session(
            &ctx,
            request.client_observed_server_side_session_id.as_deref(),
        )?;
        let ids = match InterruptType::try_from(request.interrupt_type) {
            Ok(InterruptType::All) => Ok(service::handle_interrupt_all(&ctx).await?),
            Ok(InterruptType::Tag) => {
                if let Some(Interrupt::OperationTag(tag)) = request.interrupt {
                    Ok(service::handle_interrupt_tag(&ctx, tag).await?)
                } else {
                    Err(Status::invalid_argument("operation tag is required"))
                }
            }
            Ok(InterruptType::OperationId) => {
                if let Some(Interrupt::OperationId(id)) = request.interrupt {
                    Ok(service::handle_interrupt_operation_id(&ctx, id).await?)
                } else {
                    Err(Status::invalid_argument("operation ID is required"))
                }
            }
            Ok(InterruptType::Unspecified) | Err(_) => Err(Status::invalid_argument(
                "a valid interrupt type is required",
            )),
        };
        let response = InterruptResponse {
            session_id: request.session_id.clone(),
            server_side_session_id: spark.server_side_session_id().to_string(),
            interrupted_ids: ids?,
        };
        debug_redacted(&response);
        Ok(Response::new(response))
    }

    type ReattachExecuteStream = ExecutePlanResponseStream;

    async fn reattach_execute(
        &self,
        request: Request<ReattachExecuteRequest>,
    ) -> Result<Response<Self::ReattachExecuteStream>, Status> {
        let request = request.into_inner();
        debug_redacted(&request);
        let session_id = request.session_id;
        let user_id = request.user_context.map(|u| u.user_id).unwrap_or_default();
        let ctx = self
            .session_manager
            .get_or_create_session_context(session_id, user_id)
            .await
            .map_err(SparkError::from)?;
        checked_session(
            &ctx,
            request.client_observed_server_side_session_id.as_deref(),
        )?;
        let stream =
            service::handle_reattach_execute(&ctx, request.operation_id, request.last_response_id)
                .await?;
        Ok(Response::new(stream))
    }

    async fn release_execute(
        &self,
        request: Request<ReleaseExecuteRequest>,
    ) -> Result<Response<ReleaseExecuteResponse>, Status> {
        let request = request.into_inner();
        debug_redacted(&request);
        let session_id = request.session_id.clone();
        let user_id = request.user_context.map(|u| u.user_id).unwrap_or_default();
        let ctx = self
            .session_manager
            .get_or_create_session_context(session_id, user_id)
            .await
            .map_err(SparkError::from)?;
        let spark = checked_session(
            &ctx,
            request.client_observed_server_side_session_id.as_deref(),
        )?;
        let response_id = match request.release.required("release")? {
            Release::ReleaseAll(ReleaseAll {}) => None,
            Release::ReleaseUntil(ReleaseUntil { response_id }) => Some(response_id),
        };
        service::handle_release_execute(&ctx, request.operation_id.clone(), response_id).await?;
        let response = ReleaseExecuteResponse {
            session_id: request.session_id.clone(),
            server_side_session_id: spark.server_side_session_id().to_string(),
            operation_id: Some(request.operation_id),
        };
        debug_redacted(&response);
        Ok(Response::new(response))
    }

    async fn release_session(
        &self,
        request: Request<ReleaseSessionRequest>,
    ) -> Result<Response<ReleaseSessionResponse>, Status> {
        let request = request.into_inner();
        debug_redacted(&request);
        if request.allow_reconnect {
            Err(SparkError::unsupported("reconnect session"))?;
        }
        let session_id = request.session_id.clone();
        let _user_id = request.user_context.map(|u| u.user_id).unwrap_or_default();
        self.session_manager
            .delete_session(session_id)
            .await
            .map_err(SparkError::from)?;
        // The session is gone, and with it the identity the client knew it by: an empty one is
        // what a client does not check.
        let response = ReleaseSessionResponse {
            session_id: request.session_id,
            server_side_session_id: String::new(),
        };
        debug_redacted(&response);
        Ok(Response::new(response))
    }

    async fn fetch_error_details(
        &self,
        request: Request<FetchErrorDetailsRequest>,
    ) -> Result<Response<FetchErrorDetailsResponse>, Status> {
        let request = request.into_inner();
        debug_redacted(&request);
        Err(Status::unimplemented("fetch error details"))
    }

    async fn clone_session(
        &self,
        request: Request<CloneSessionRequest>,
    ) -> Result<Response<CloneSessionResponse>, Status> {
        let request = request.into_inner();
        debug_redacted(&request);
        Err(Status::unimplemented("clone session"))
    }

    async fn get_status(
        &self,
        request: Request<GetStatusRequest>,
    ) -> Result<Response<GetStatusResponse>, Status> {
        debug_redacted(&request.into_inner());
        Err(Status::unimplemented("get status"))
    }
}

#[cfg(test)]
mod tests {
    use tonic::metadata::MetadataMap;

    use super::*;

    fn timeout(value: &str) -> Option<Duration> {
        let mut metadata = MetadataMap::new();
        metadata.insert("grpc-timeout", value.parse().ok()?);
        grpc_timeout(&metadata)
    }

    #[test]
    fn grpc_timeouts_are_read_as_the_protocol_writes_them() {
        assert_eq!(timeout("2H"), Some(Duration::from_secs(7200)));
        assert_eq!(timeout("10M"), Some(Duration::from_secs(600)));
        assert_eq!(timeout("30S"), Some(Duration::from_secs(30)));
        assert_eq!(timeout("250m"), Some(Duration::from_millis(250)));
        assert_eq!(
            timeout("99999999u"),
            Some(Duration::from_micros(99_999_999))
        );
        assert_eq!(timeout("5n"), Some(Duration::from_nanos(5)));
        for invalid in ["S", "123456789S", "10s", "1.5S", "-1S"] {
            assert_eq!(timeout(invalid), None, "{invalid}");
        }
        assert_eq!(grpc_timeout(&MetadataMap::new()), None);
    }

    #[tokio::test]
    async fn streaming_commands_are_unsupported() {
        use std::sync::Weak;

        use lakeserve_common::unsupported::STRUCTURED_STREAMING_MESSAGE;

        use crate::spark::connect::command::CommandType;
        use crate::spark::connect::{
            StreamingQueryCommand, StreamingQueryListenerBusCommand, StreamingQueryManagerCommand,
            WriteStreamOperationStart,
        };

        let commands = [
            CommandType::WriteStreamOperationStart(WriteStreamOperationStart {
                format: "console".to_string(),
                ..Default::default()
            }),
            CommandType::StreamingQueryCommand(StreamingQueryCommand::default()),
            CommandType::StreamingQueryManagerCommand(StreamingQueryManagerCommand::default()),
            CommandType::StreamingQueryListenerBusCommand(
                StreamingQueryListenerBusCommand::default(),
            ),
        ];
        let ctx = SessionContext::new();
        for command in commands {
            let metadata = ExecutorMetadata {
                operation_id: "op".to_string(),
                tags: vec![],
                reattachable: false,
                execution: Weak::new(),
            };
            let error = handle_command(&ctx, command, metadata).await.err();
            assert!(
                matches!(
                    &error,
                    Some(SparkError::NotSupported(message))
                        if message == STRUCTURED_STREAMING_MESSAGE
                ),
                "{error:?}"
            );
        }
    }
}
