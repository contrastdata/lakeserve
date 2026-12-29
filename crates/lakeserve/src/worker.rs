//! The worker role: runs the stage tasks its coordinators send.

use std::error::Error;
use std::sync::Arc;

use datafusion::common::Result;
use datafusion::execution::{FunctionRegistry, SessionState, SessionStateBuilder};
use datafusion::logical_expr::AggregateUDF;
use datafusion::physical_plan::reuse::{PlanArtifacts, PlanReuse};
use datafusion::prelude::SessionConfig;
use lakeserve_common::config::AppConfig;
use lakeserve_common::runtime::RuntimeHandle;
use lakeserve_common_datafusion::session::repartition::RepartitionBufferConfig;
use lakeserve_common_datafusion::session::topology::Deployment;
use lakeserve_distributed::{ExecutionCodecs, WorkerOptions, run_worker_until};
use lakeserve_execution::options::default_session_options;
use lakeserve_session::runtime::{RuntimeEnvFactory, check_aggregate_functions};

use crate::budget::{MemoryBudget, NodeRole};
use crate::cli::WorkerArgs;
use crate::config::Config;
use crate::node::{Node, Runtimes, TelemetryGuard, finish_cleanups, read_secret, shutdown_signal};
use crate::os::host_name;
use crate::spill::place_spill_files;

#[expect(
    clippy::disallowed_methods,
    reason = "a worker's CPU slots stand for its own cores"
)]
pub(crate) fn run(
    mut config: Config,
    memory: u64,
    args: WorkerArgs,
    server: crate::Server,
) -> Result<(), Box<dyn Error>> {
    let codecs = Arc::new(ExecutionCodecs::try_new(server.codecs)?);
    let functions = server.extensions.aggregate_functions;
    check_aggregate_functions(&functions)?;
    let secret = read_secret(&args.mesh_secret_file)?;
    let budget = MemoryBudget::new(&config, memory, NodeRole::Worker)?;
    let spill = place_spill_files(&mut config)?;
    let Config {
        app,
        block_cache,
        mesh,
        admission,
        ..
    } = config;
    admission.install_cpu_slots(std::thread::available_parallelism().map_or(1, |n| n.get()));
    let app = Arc::new(app);
    let runtimes = Runtimes::try_new(&app, mesh.threads, true)?;
    // Telemetry starts on the runtime and shuts down outside it, as shutting down blocks on it.
    let _telemetry = runtimes.block_on(async { TelemetryGuard::try_new(&app) })?;
    runtimes.block_on(async {
        let node = Node::start(
            &app,
            &block_cache,
            Deployment::Mesh,
            &budget,
            spill,
            &runtimes.handle(),
            args.metrics_address,
            None,
        )?;
        if let Some(serving) = runtimes.serving() {
            node.block_cache.serve_peers_on(serving.clone());
        }
        let session = worker_session(&app, runtimes.handle(), &node, codecs, functions)?;
        let options = WorkerOptions {
            id: args.id.unwrap_or_else(host_name),
            coordinators: args.coordinator,
            secret,
            mesh_address: args.mesh_address,
            compression: mesh.compression,
            connections_per_peer: mesh.connections_per_peer,
            mesh: runtimes.mesh().clone(),
            background: runtimes.background().clone(),
        };
        run_worker_until(session, options, shutdown_signal()).await?;
        finish_cleanups().await;
        Ok(())
    })
}

/// The session a worker runs its tasks in. Each query runs with its session's options, which
/// its coordinator sends.
fn worker_session(
    config: &Arc<AppConfig>,
    runtime: RuntimeHandle,
    node: &Node,
    codecs: Arc<ExecutionCodecs>,
    functions: Vec<Arc<AggregateUDF>>,
) -> Result<SessionState> {
    let resources = &node.resources;
    let runtime_env =
        RuntimeEnvFactory::new(Arc::clone(config), runtime, resources.clone()).create(Ok)?;
    let mut session_config = SessionConfig::from(default_session_options())
        .with_extension(codecs)
        .with_extension(Arc::new(RepartitionBufferConfig::new(
            config.execution.repartition_buffer_size,
        )))
        .with_extension(Arc::clone(&resources.iceberg_cache))
        // Tasks preload into the cache what planning read for them.
        .with_extension(Arc::clone(&node.block_cache));
    if let Some(provider) = resources.parquet_reader_factory.clone() {
        session_config.set_extension(Arc::new(provider));
    }
    // Each worker keeps what its own tasks compute, for the tasks of later queries.
    if let Some(artifacts) = &resources.plan_artifacts {
        session_config.set_extension(Arc::clone(artifacts));
        let artifacts = Arc::clone(artifacts) as Arc<dyn PlanArtifacts>;
        session_config.set_extension(Arc::new(PlanReuse(artifacts)));
    }
    let mut state = SessionStateBuilder::new()
        .with_config(session_config)
        .with_runtime_env(runtime_env)
        // Built-in functions, which decoding plans needs.
        .with_default_features()
        .build();
    for function in functions {
        state.register_udaf(function)?;
    }
    Ok(state)
}
