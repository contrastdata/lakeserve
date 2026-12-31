//! Running a task: its query's context, the writers of the exchanges it feeds, and its output.

use std::collections::HashMap;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::{
    DataFusionError, Result, exec_err, internal_datafusion_err, internal_err,
};
use datafusion::execution::TaskContext;
use datafusion::execution::memory_pool::MemoryConsumer;
use datafusion::physical_expr::PhysicalExprRef;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_plan::ExecutionPlan;
use futures::StreamExt;
use lakeserve_common_datafusion::session::policy::QueryPolicy;
use lakeserve_common_datafusion::session::topology::Role;
use lakeserve_execution::memory_pool::{execute_query, query_memory, task_context_in};
use lakeserve_execution::options::LakeserveOptions;
use lakeserve_execution::reuse::fingerprints_for_query;
use lakeserve_memory::Tracked;
use lakeserve_mesh::proto::{RuntimeFilterUse, ShuffleStage, StartTask, TaskCost};
use lakeserve_mesh::{Mux, StreamSender};
use prost::Message;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

use super::stage::{SharedBinding, install_planned_files, prepare_stage};
use super::{RunningQuery, Worker};
use crate::analyze::report_metrics;
use crate::error::{fail_stream, worker_lost};
use crate::extension::{BUILTINS, ExecutionCodecs};
use crate::ipc::BatchEncoder;
use crate::prepare::StageBinding;
use crate::proto::subquery_values::SubqueryValues;
use crate::proto::{RemoteExecutionCodec, decode_remote_physical_expr};
use crate::query::{decode_policy, decode_role};
use crate::reports::report_stage;
use crate::runtime_filter::{
    FilterKey, RuntimeFilter, RuntimeFilterRegistry, ScanFilter, complete_unfilled,
    unfilled_scan_filters,
};
use crate::shared_build::decode_rows;
use crate::shuffle::{ExchangeKey, ShuffleWriter, Stop, TaskInputs};
use crate::steer::{SteerContext, Steering, install};

impl Worker {
    /// Learns that the coordinator at `address` planned the scans of `plan`, a stage of a task that
    /// runs with `ctx`, for the first reads of their footers to ask it; nothing for a session that
    /// does not read peers' caches.
    fn learn_planner(
        &self,
        address: &str,
        ctx: &TaskContext,
        plan: &Arc<dyn ExecutionPlan>,
    ) -> Result<()> {
        let options = LakeserveOptions::of(ctx.session_config().options())?;
        if let Some(blocks) = &self.blocks
            && options.distributed.peer_cache_reads
        {
            blocks.learn_planner(address, plan);
        }
        Ok(())
    }

    /// The task context that every task and stage of the request's query shares, with the
    /// options of the query's session and one memory pool for the query, which holds the grant the
    /// coordinator admitted the query with here, and the token cancelled when the query ends.
    pub(super) fn query(
        &self,
        request: &StartTask,
        coordinator: &str,
    ) -> Result<(Arc<TaskContext>, CancellationToken)> {
        let mut queries = self.queries.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(running) = queries.running.get(&request.query_id)
            && let Some(context) = running.context.upgrade()
        {
            return Ok((context, running.ended.clone()));
        }
        if queries.ended.contains(&request.query_id) {
            return exec_err!("query {} ended before its task started", request.query_id);
        }
        (queries.running).retain(|_, running| running.context.strong_count() > 0);
        // Its functions take the options of the query, such as its time zone.
        let state = self
            .sessions
            .with_options(&request.options, &request.unset_options)?;
        let mut config = state.config().clone();
        if self.shared {
            // The context is also held by shuffle producers that outlive the task's reply.
            let weight = match decode_role(request.role) {
                Role::WorkerWhole => 1,
                Role::WorkerStage | Role::Local | Role::CoordinatorRemainder => self.cores,
            };
            config.set_extension(Arc::new(self.active.start(coordinator, weight)));
        }
        // The query runs here as it does on the coordinator: a rerun after running out of
        // memory is one here too. Its pool holds the grant the coordinator admitted it with here.
        let mut policy = decode_policy(request.policy.as_ref());
        policy.memory_grant = policy
            .memory_grant
            .and_then(|grant| self.grants.register(coordinator, grant));
        policy.install(&mut config);
        // The stages of the query on this worker share the fingerprints of their nodes.
        if let Some(fingerprints) = fingerprints_for_query(config.options()) {
            config.set_extension(fingerprints);
        }
        let context = task_context_in(&state, uuid::Uuid::new_v4().to_string(), config)
            .inspect_err(|_| {
                if let Some(grant) = policy.memory_grant {
                    self.grants.forget(grant);
                }
            })?;
        let ended = CancellationToken::new();
        let running = RunningQuery {
            context: Arc::downgrade(&context),
            ended: ended.clone(),
        };
        queries.running.insert(request.query_id.clone(), running);
        Ok((context, ended))
    }

    /// The queries that have work here, of every coordinator.
    fn running_queries(&self) -> usize {
        let queries = self.queries.lock().unwrap_or_else(|e| e.into_inner());
        queries
            .running
            .values()
            .filter(|running| !running.ended.is_cancelled() && running.context.strong_count() > 0)
            .count()
    }

    /// Stops what still runs for `query`, which has ended on the coordinator.
    pub(super) fn end_query(&self, query: &str) {
        let mut queries = self.queries.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(running) = queries.end(query) {
            running.end();
        }
        self.shared_builds.end_query(query);
    }

    /// Stops what still runs for every query, as the worker stops.
    pub(super) fn end_all_queries(&self) {
        let mut queries = self.queries.lock().unwrap_or_else(|e| e.into_inner());
        for (_, running) in queries.running.drain() {
            running.end();
        }
        self.shared_builds.end_all();
    }
}

impl RunningQuery {
    /// Stops the query's writers, and its scans that are amid a row group. The writers first, so
    /// that they end as stopped rather than as failed by their scans.
    fn end(&self) {
        self.ended.cancel();
        if let Some(memory) = self.context.upgrade().and_then(|ctx| query_memory(&ctx)) {
            memory.end();
        }
    }
}

/// Only completed polls have been charged. The last, still running poll is
/// deliberately left out. With slot accounting off there is no sample.
fn task_cost(ran: Duration, elapsed: Duration) -> Option<TaskCost> {
    let cpu_us = ran.as_micros() as u64;
    let elapsed_us = elapsed.as_micros() as u64;
    (cpu_us > 0 && elapsed_us > 0).then_some(TaskCost { cpu_us, elapsed_us })
}

/// Runs the task of `request`, streaming its output on `sender`.
pub(super) async fn run_task(
    worker: Arc<Worker>,
    mut request: StartTask,
    mut sender: StreamSender,
    ctx: Arc<TaskContext>,
    ended: CancellationToken,
    coordinator: Mux,
    coordinator_address: String,
) {
    // The writers that the task starts feed other workers' tasks and outlive it if it succeeds,
    // until the query ends. If it fails or is cancelled, the query's attempt is over, and they
    // fail their readers as it failed; a cancelled task may run elsewhere instead.
    let (stop, stopped) = watch::channel(None);
    let stop_writers = Stop {
        task: stopped,
        query: ended,
    };
    let planned_files = std::mem::take(&mut request.planned_files);
    install_planned_files(&ctx, planned_files);
    // The rows of the shared builds that this request carries, kept until the query ends here;
    // the tasks of the query that read them wait for them.
    let shared = SharedBinding {
        store: &worker.shared_builds,
        query: request.query_id.clone(),
        coordinator: coordinator_address,
        ended: stop_writers.query.clone(),
    };
    for build in std::mem::take(&mut request.shared_builds) {
        let kept = decode_rows(&build.rows).and_then(|rows| {
            shared.store.put(
                &shared.query,
                &shared.coordinator,
                build.id,
                rows,
                &ctx,
                &shared.ended,
            )
        });
        if let Err(e) = kept {
            if !shared.ended.is_cancelled() {
                log::warn!(
                    "cannot keep shared build {} of query {}: {e}",
                    build.id,
                    request.query_id
                );
            }
            let _ = fail_stream(sender, &e).await;
            return;
        }
    }
    let cancellation = sender.cancellation();
    let analyze = QueryPolicy::of(ctx.session_config()).analyze;
    // The task's own stage, once prepared, for what it measured even if it is cancelled.
    let stage = OnceLock::new();
    // CPU slots already count the time this query's tasks run, across threads and
    // excluding waits for a slot. Other queries and peer service have their own
    // accounting. A shared work group would include more than this execution.
    let measurement = if request.measure_work && decode_role(request.role) == Role::WorkerWhole {
        query_memory(&ctx)
            .filter(|memory| memory.work().is_none())
            .map(|memory| (Instant::now(), memory))
    } else {
        None
    };
    let outcome = tokio::select! {
        outcome = run_plan(&worker, &request, &mut sender, ctx, stop_writers, &coordinator, &stage, &shared) => Some(outcome),
        () = cancellation.cancelled() => None,
    };
    if analyze && let Some(plan) = stage.get() {
        let complete = matches!(outcome, Some(Ok(()))) && !sender.is_cancelled();
        // Sent ahead of the stream's end, which queues behind its data.
        report_metrics(
            &coordinator,
            plan,
            &request.query_id,
            request.attempt,
            0,
            complete,
        )
        .await;
    }
    let outcome = match outcome {
        Some(outcome) if !sender.is_cancelled() => outcome,
        _ => {
            let reason = "the task that started the exchange was cancelled";
            let _ = stop.send(Some(Arc::new(worker_lost(reason.to_string()))));
            return;
        }
    };
    let reply = match outcome {
        Ok(()) => {
            if let Some((start, memory)) = measurement
                && let Some(cost) = task_cost(memory.slots().ran(), start.elapsed())
            {
                sender.finish_with(cost.encode_to_vec().into()).await
            } else {
                sender.finish().await
            }
        }
        Err(e) => {
            log::warn!("task of query {} failed: {e}", request.query_id);
            let e = Arc::new(e);
            let _ = stop.send(Some(Arc::clone(&e)));
            fail_stream(sender, &e).await
        }
    };
    if let Err(e) = reply {
        log::debug!("cannot end a task of query {}: {e}", request.query_id);
    }
}

/// Match the planner's identities to the actual tables held after this stage ran. As
/// for runtime filters, hash join ordinals survive worker-local wrappers and spill rules.
fn observe_builds(routing_builds: &[Vec<u8>], plan: &Arc<dyn ExecutionPlan>, ctx: &TaskContext) {
    if !routing_builds.is_empty()
        && let Some(cache) = ctx
            .session_config()
            .get_extension::<lakeserve_execution::reuse::ArtifactCache>()
        && let Ok(keys) = crate::planner::join_build_keys(plan, ctx.session_config())
        && keys.len() == routing_builds.len()
    {
        for (routing, actual) in routing_builds.iter().zip(keys) {
            if let (Ok(bytes), Some(actual)) = (routing.as_slice().try_into(), actual) {
                cache.observe_build(
                    datafusion::physical_plan::fingerprint::Fingerprint::from_bytes(bytes),
                    actual,
                );
            }
        }
    }
}

/// Starts the writers of the exchanges the task feeds, then streams the output of its stage.
async fn run_plan(
    worker: &Worker,
    request: &StartTask,
    sender: &mut StreamSender,
    ctx: Arc<TaskContext>,
    stop: Stop,
    coordinator: &Mux,
    stage: &OnceLock<Arc<dyn ExecutionPlan>>,
    shared: &SharedBinding<'_>,
) -> Result<()> {
    let task = Arc::new(TaskInputs {
        query_id: request.query_id.clone(),
        attempt: request.attempt,
        inputs: request
            .inputs
            .iter()
            .map(|input| (input.exchange, Arc::new(input.clone())))
            .collect(),
        addresses: request
            .peers
            .iter()
            .map(|peer| (peer.worker_id.clone(), peer.address.clone()))
            .collect(),
        peers: Arc::clone(&worker.peers),
        filter_builds: request.filter_builds.clone(),
        local_filters: Arc::clone(&worker.runtime_filters),
    });
    for stage in &request.producers {
        start_writer(
            worker,
            request,
            stage,
            &task,
            &ctx,
            stop.clone(),
            coordinator,
            shared,
        )
        .await?;
    }
    // The task's own stage is the whole plan when the coordinator placed it on this worker alone.
    let role = decode_role(request.role);
    let input = if request.input_bytes != 0 {
        let mut receiver = sender
            .request_input()
            .await
            .map_err(crate::write_input::error)?;
        receiver
            .expect(request.input_bytes)
            .await
            .map_err(crate::write_input::error)?;
        Some(receiver)
    } else {
        None
    };
    let (plan, subqueries) = prepare_stage(
        &request.plan,
        role,
        worker.cores,
        worker.running_queries(),
        StageBinding {
            stage: 0,
            task: &task,
            file_tables: &request.file_tables,
            shared,
            ctx: &ctx,
        },
        input,
    )
    .await?;
    worker.learn_planner(&shared.coordinator, &ctx, &plan)?;
    let (plan, ranges) = crate::repeated_reads::share(&ctx, plan)?;
    let (plan, limit) = crate::progressive_limit::install(&ctx, plan)?;
    // Last: a scan rebuilt after it would not read the queue it installs.
    let mut steering = Steering::default();
    let plan = install(
        plan,
        &request.steered,
        &SteerContext {
            queues: &worker.steered,
            coordinator: &shared.coordinator,
            mux: coordinator,
            query: &request.query_id,
            ctx: &ctx,
            blocks: worker.blocks.as_ref(),
            peers: &request.peers,
        },
        &mut steering,
    )?;
    let _ = stage.set(Arc::clone(&plan));
    let outcome = send_output(Arc::clone(&plan), Arc::clone(&ctx), &worker.encoder, sender).await;
    drop(limit);
    drop(steering);
    drop(ranges);
    if outcome.is_ok() {
        observe_builds(&request.routing_builds, &plan, &ctx);
    }
    if request.observe {
        let complete = outcome.is_ok();
        report_stage(
            coordinator,
            &plan,
            &subqueries,
            &request.query_id,
            request.attempt,
            0,
            complete,
        )
        .await;
    }
    outcome
}

/// Starts the writer of an exchange that the task's request names.
async fn start_writer(
    worker: &Worker,
    request: &StartTask,
    stage: &ShuffleStage,
    task: &Arc<TaskInputs>,
    ctx: &Arc<TaskContext>,
    stop: Stop,
    coordinator: &Mux,
    shared: &SharedBinding<'_>,
) -> Result<()> {
    if stage.partition_count == 0 {
        return internal_err!("exchange {} has no partitions", stage.exchange);
    }
    let (plan, subqueries) = prepare_stage(
        &stage.plan,
        Role::WorkerStage,
        worker.cores,
        worker.running_queries(),
        StageBinding {
            stage: stage.exchange,
            task,
            file_tables: &stage.file_tables,
            shared,
            ctx,
        },
        None,
    )
    .await?;
    worker.learn_planner(&shared.coordinator, ctx, &plan)?;
    let (plan, ranges) = crate::repeated_reads::share(ctx, plan)?;
    let mut steering = Steering::default();
    let plan = install(
        plan,
        &stage.steered,
        &SteerContext {
            queues: &worker.steered,
            coordinator: &shared.coordinator,
            mux: coordinator,
            query: &request.query_id,
            ctx,
            blocks: worker.blocks.as_ref(),
            peers: &request.peers,
        },
        &mut steering,
    )?;
    // Once the writer ends, what its stage observed goes to the coordinator's history, and for
    // EXPLAIN ANALYZE, what its operators measured.
    let observe = stage.observe;
    let analyze = QueryPolicy::of(ctx.session_config()).analyze;
    let report = (observe || analyze || !stage.routing_builds.is_empty()).then(|| StageReport {
        coordinator: coordinator.clone(),
        plan: Arc::clone(&plan),
        query_id: request.query_id.clone(),
        attempt: request.attempt,
        exchange: stage.exchange,
        observe,
        subqueries,
        routing_builds: stage.routing_builds.clone(),
        analyze,
    });
    let schema = plan.schema();
    let hash_exprs = stage
        .hash_exprs
        .iter()
        .map(|expr| decode_remote_physical_expr(ctx, &RemoteExecutionCodec, expr, &schema))
        .collect::<Result<Vec<_>>>()?;
    let key = ExchangeKey {
        query: request.query_id.clone(),
        attempt: request.attempt,
        exchange: stage.exchange,
    };
    let readers = worker
        .exchanges
        .claim(&key, stage.partition_count as usize)?;
    let filters = request
        .filter_uses
        .iter()
        // A filter forwarded to this stage's scans checks keys that are not its rows' columns.
        .filter(|used| used.exchange == stage.exchange && used.scan_exchange.is_none())
        .map(|used| {
            let partitions = stage.partition_count as usize;
            writer_filter(worker, used, &key, partitions, &hash_exprs, &schema, ctx)
        })
        .collect::<Result<Vec<_>>>()?;
    let codecs = ctx.session_config().get_extension::<ExecutionCodecs>();
    let unfilled = unfilled_scan_filters(&plan, codecs.as_deref().unwrap_or(&BUILTINS))?;
    let partitions = stage.partition_count as usize;
    let scan_filters = scan_filters(worker, request, &key, unfilled, partitions)?;
    let writer = ShuffleWriter {
        key,
        plan,
        hash_exprs,
        filters,
        scan_filters,
        encoder: worker.encoder.clone(),
        readers,
        exchanges: Arc::clone(&worker.exchanges),
    };
    spawn_writer(
        writer,
        &worker.runtime_filters,
        Arc::clone(ctx),
        stop,
        report,
        (ranges, steering),
    );
    Ok(())
}

/// Where and what a writer's stage reports once it ends.
struct StageReport {
    coordinator: Mux,
    plan: Arc<dyn ExecutionPlan>,
    query_id: String,
    attempt: u32,
    exchange: u32,
    /// Whether it reports what it observed, for the coordinator's history.
    observe: bool,
    /// The values of the scalar subqueries the stage uses, by which it keys what it observed.
    subqueries: SubqueryValues,
    routing_builds: Vec<Vec<u8>>,
    /// Whether it reports what its operators measured, for EXPLAIN ANALYZE.
    analyze: bool,
}

/// Runs `writer` detached, since it outlives the task that started it.
fn spawn_writer(
    writer: ShuffleWriter,
    runtime_filters: &Arc<RuntimeFilterRegistry>,
    ctx: Arc<TaskContext>,
    stop: Stop,
    report: Option<StageReport>,
    held: (Option<Arc<crate::repeated_reads::Ranges>>, Steering),
) {
    let (key, filtered) = (writer.key.clone(), !writer.filters.is_empty());
    let runtime_filters = Arc::clone(runtime_filters);
    let memory = query_memory(&ctx);
    let write = async move {
        let outcome = writer.run(Arc::clone(&ctx), stop).await;
        drop(held);
        if let Err(e) = &outcome {
            log::warn!(
                "exchange {} of query {} failed: {e}",
                key.exchange,
                key.query
            );
        }
        // A stage that was stopped, as when its query ends without reading it, did not run to
        // its end: its joins' builds may be partial, and the rows its operators counted are
        // lower bounds, which the coordinator's history must not keep as exact.
        let complete = matches!(outcome, Ok(true));
        if let Some(report) = report {
            if complete {
                observe_builds(&report.routing_builds, &report.plan, &ctx);
            }
            if report.observe {
                report_stage(
                    &report.coordinator,
                    &report.plan,
                    &report.subqueries,
                    &report.query_id,
                    report.attempt,
                    report.exchange,
                    complete,
                )
                .await;
            }
            if report.analyze {
                report_metrics(
                    &report.coordinator,
                    &report.plan,
                    &report.query_id,
                    report.attempt,
                    report.exchange,
                    complete,
                )
                .await;
            }
        }
        if filtered {
            runtime_filters.finish(&key);
        }
    };
    tokio::spawn(Tracked::new(write, memory));
}

/// A runtime filter that a writer applies, with the keys of the rows it checks: the exchange's
/// hash keys, or the columns the filter names. Its parts take memory of the query's pool.
fn writer_filter(
    worker: &Worker,
    used: &RuntimeFilterUse,
    key: &ExchangeKey,
    partitions: usize,
    hash_exprs: &[PhysicalExprRef],
    schema: &SchemaRef,
    ctx: &TaskContext,
) -> Result<(Arc<RuntimeFilter>, Vec<PhysicalExprRef>)> {
    let keys = if used.key_columns.is_empty() {
        hash_exprs.to_vec()
    } else {
        used.key_columns
            .iter()
            .map(|&column| {
                let index = column as usize;
                let field = schema
                    .fields()
                    .get(index)
                    .ok_or_else(|| internal_datafusion_err!("no column {index} to filter by"))?;
                Ok(Arc::new(Column::new(field.name(), index)) as PhysicalExprRef)
            })
            .collect::<Result<Vec<_>>>()?
    };
    let filter_key = FilterKey {
        exchange: key.clone(),
        filter: used.filter,
    };
    let filter = worker
        .runtime_filters
        .filter(&filter_key, used.owners as usize);
    filter.owned_by(&used.partition_owners, partitions)?;
    filter.reserve(MemoryConsumer::new("RuntimeFilter").register(ctx.memory_pool()));
    Ok((filter, keys))
}

/// The dynamic filters of joins in the scans of a writer's stage, those `unfilled` by its nodes, that the request's runtime
/// filters fill before the scans read: those of the stage's exchange, and those forwarded to its
/// scans from an exchange above it (`RuntimeFilterUse.scan_exchange`), whose parts this worker
/// holds as that exchange's. Any other that no node of the stage fills is completed now, so that
/// the scans never wait for it.
fn scan_filters(
    worker: &Worker,
    request: &StartTask,
    key: &ExchangeKey,
    mut unfilled: HashMap<u64, PhysicalExprRef>,
    partitions: usize,
) -> Result<Vec<ScanFilter>> {
    let mut scan_filters = vec![];
    for used in &request.filter_uses {
        let scanned_by = used.scan_exchange.unwrap_or(used.exchange);
        let Some(id) = used.scan_filter.filter(|_| scanned_by == key.exchange) else {
            continue;
        };
        let Some(dynamic) = unfilled.remove(&id) else {
            continue;
        };
        let filter_key = FilterKey {
            exchange: ExchangeKey {
                exchange: used.exchange,
                ..key.clone()
            },
            filter: used.filter,
        };
        let filter = worker
            .runtime_filters
            .filter(&filter_key, used.owners as usize);
        // A partitioned join's parts are by the partitions of its probe exchange.
        let partitions = match used.partitions {
            0 => partitions,
            of_exchange => of_exchange as usize,
        };
        filter.owned_by(&used.partition_owners, partitions)?;
        scan_filters.push(
            ScanFilter::new(
                filter,
                dynamic,
                Duration::from_millis(used.scan_wait_ms),
                partitions,
            )
            .applied_late(used.apply_late),
        );
    }
    unfilled.values().for_each(complete_unfilled);
    Ok(scan_filters)
}

/// Streams the task's output to the coordinator.
async fn send_output(
    plan: Arc<dyn ExecutionPlan>,
    ctx: Arc<TaskContext>,
    encoder: &BatchEncoder,
    sender: &mut StreamSender,
) -> Result<()> {
    let mut completions =
        lakeserve_iceberg::physical_plan::writer_completion::WriterCompletions::for_plan(&plan)?;
    let actions =
        plan.schema() == lakeserve_iceberg::physical_plan::action_schema::iceberg_action_schema()?;
    let mut stream = execute_query(plan, ctx)?;
    while let Some(batch) = stream.next().await {
        let batch = batch?;
        if batch.num_rows() == 0 {
            continue;
        }
        if actions {
            let (_, _, metadata) =
                lakeserve_iceberg::physical_plan::action_schema::decode_actions_and_meta_from_batch(
                    &batch,
                )?;
            for meta in metadata {
                completions.observe(&meta)?;
            }
        }
        sender
            .send(encoder.encode(&batch)?)
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
    }
    if actions {
        completions.finish()?;
    }
    Ok(())
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::execution::SendableRecordBatchStream;
    use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
    use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};
    use lakeserve_mesh::proto::StageMetrics;
    use lakeserve_mesh::{
        Connection, ControlFrame, Frame, FrameKind, MeshCompression, Secret, StreamReceiver,
    };
    use tokio::net::TcpListener;
    use tokio::runtime::Handle;
    use tokio::sync::mpsc::Receiver;
    use tokio::sync::oneshot;

    use super::*;
    use crate::shuffle::ExchangeRegistry;

    #[test]
    fn task_cost_requires_accounted_execution_and_elapsed_time() {
        let ran = Duration::from_millis(800);
        let wall = Duration::from_millis(125);
        assert_eq!(task_cost(Duration::ZERO, wall), None);
        assert_eq!(task_cost(ran, Duration::ZERO), None);
        assert_eq!(
            task_cost(ran, wall),
            Some(TaskCost {
                cpu_us: 800_000,
                elapsed_us: 125_000,
            })
        );
    }

    /// A partition of no rows that ends, or never does.
    #[derive(Debug)]
    struct NoRows {
        schema: SchemaRef,
        ends: bool,
    }

    impl PartitionStream for NoRows {
        fn schema(&self) -> &SchemaRef {
            &self.schema
        }

        fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
            let rows = if self.ends {
                futures::stream::empty().boxed()
            } else {
                futures::stream::pending().boxed()
            };
            Box::pin(RecordBatchStreamAdapter::new(
                Arc::clone(&self.schema),
                rows,
            ))
        }
    }

    /// A worker's connection to its coordinator, what the coordinator receives over it, and a
    /// stream that the coordinator reads from the worker, both of its ends.
    async fn coordinator() -> (Mux, Receiver<ControlFrame>, StreamSender, StreamReceiver) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let secret = Secret::new(b"test");
        let accepted = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            Connection::accept(stream, &Secret::new(b"test"), &Handle::current())
                .await
                .unwrap()
        });
        let connection = Connection::connect(address, &secret, &Handle::current())
            .await
            .unwrap();
        let (coordinator, received) = Mux::new(connection);
        let (worker, mut control) = Mux::new(accepted.await.unwrap());
        let receiver = coordinator.open();
        let read = Frame::new(FrameKind::ShuffleRead, receiver.id(), bytes::Bytes::new());
        coordinator.send(read).await.unwrap();
        let sender = control.recv().await.unwrap().stream.unwrap();
        (worker, received, sender, receiver)
    }

    /// Runs a writer of one partition of no rows that `ends` or never does, as a task starts
    /// it, and returns whether its stage reports that it ran to its end; `stop` runs once the
    /// writer has started.
    async fn reported_complete(ends: bool, stop: impl FnOnce(&CancellationToken)) -> bool {
        // The reader keeps its end for the test: it does not cancel.
        let (worker, mut received, stream, _reader) = coordinator().await;
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, true)]));
        let partition = NoRows {
            schema: Arc::clone(&schema),
            ends,
        };
        let plan: Arc<dyn ExecutionPlan> = Arc::new(
            StreamingTableExec::try_new(
                schema,
                vec![Arc::new(partition)],
                None,
                vec![],
                false,
                None,
            )
            .unwrap(),
        );
        let (attach, reader) = oneshot::channel();
        let _ = attach.send(stream);
        let writer = ShuffleWriter {
            key: ExchangeKey {
                query: "q".into(),
                attempt: 0,
                exchange: 1,
            },
            plan: Arc::clone(&plan),
            hash_exprs: vec![Arc::new(Column::new("a", 0))],
            filters: vec![],
            scan_filters: vec![],
            encoder: BatchEncoder::new(MeshCompression::None),
            readers: vec![reader],
            exchanges: Arc::new(ExchangeRegistry::default()),
        };
        let (_task, stopped) = watch::channel(None);
        let query = CancellationToken::new();
        let report = StageReport {
            coordinator: worker,
            plan,
            query_id: "q".to_string(),
            attempt: 0,
            exchange: 1,
            observe: true,
            subqueries: Default::default(),
            routing_builds: vec![],
            analyze: true,
        };
        spawn_writer(
            writer,
            &Arc::new(RuntimeFilterRegistry::default()),
            Arc::new(TaskContext::default()),
            Stop {
                task: stopped,
                query: query.clone(),
            },
            Some(report),
            (None, Steering::default()),
        );
        stop(&query);
        let received = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let ControlFrame { frame, .. } = received.recv().await.unwrap();
                if frame.kind == FrameKind::StageMetrics {
                    return frame.decode_message::<StageMetrics>().unwrap();
                }
            }
        });
        received.await.unwrap().complete
    }

    #[tokio::test]
    async fn a_stage_whose_inputs_ended_reports_that_it_ran_to_its_end() {
        assert!(reported_complete(true, |_| {}).await);
    }

    /// A stage that its query stopped counted only the rows it read until then, none here. Were
    /// it to report that it ran to its end, the coordinator's history would keep those counts as
    /// exact and plan the next run of the query as if its operators returned no rows.
    #[tokio::test]
    async fn a_stage_that_its_query_stopped_reports_that_it_did_not_run_to_its_end() {
        assert!(!reported_complete(false, CancellationToken::cancel).await);
    }
}
